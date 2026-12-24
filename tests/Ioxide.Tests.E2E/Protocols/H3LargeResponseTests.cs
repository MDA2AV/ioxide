using System.Text;
using ioxide;
using ioxide.http3;
using ioxide.nghttp3;
using ioxide.ngtcp2;

namespace Ioxide.Tests;

/// <summary>
/// HTTP/3 responses bigger than a connection's send retention: 16 MiB unacknowledged before a
/// producer has to wait, 32 MiB before the connection is closed as one that ignored the wait. A
/// buffered handler hands its body over whole, so the connection has to feed it out as the peer
/// acks it rather than take it all into retention.
/// </summary>
internal static class H3LargeResponseTests
{
    private static readonly byte[] Big = CreateBody(40 << 20);
    private static readonly byte[] OneMiB = CreateBody(1 << 20);

    private static byte[] CreateBody(int length)
    {
        var body = new byte[length];
        body.AsSpan().Fill((byte)'x');
        return body;
    }

    private static readonly string[] Stacks = ["ioxide.http3", "ioxide.http3 async", "nghttp3"];

    private static Func<QuicConnection, Task> ServeBuffered(string stack, byte[] body) => stack switch
    {
        "ioxide.http3" => conn => new Http3Connection(conn).RunAsync(_ => new Http3Response { Body = body }),
        "ioxide.http3 async" => conn => new Http3Connection(conn).RunAsync((_, _) => ValueTask.FromResult(new Http3Response { Body = body })),
        _ => conn => new Nghttp3Connection(conn).RunAsync(_ => new Nghttp3Response { Body = body }),
    };

    public static void Register(Runner runner)
    {
        foreach (string stack in Stacks)
        {
            string s = stack;

            runner.Test($"h3 buffered ({s}): a response past the send-retention ceiling is served whole", () =>
            {
                using H3TestClient client = Connect(s, Big);

                (int status, string body) = client.Get("/big", timeoutMs: 60_000);
                Assert.True(status == 200 && body.Length == Big.Length,
                    $"got status {status} and {body.Length} of {Big.Length} bytes: the connection was closed at the backstop");
            });

            runner.Test($"h3 buffered ({s}): 40 one-MiB responses at once on one connection are all served", () =>
            {
                // The shape that found it: h2load's 32 streams of 1 MiB each, handed over together.
                using H3TestClient client = Connect(s, OneMiB);

                (int Status, long BodyLength)[] responses = client.GetConcurrent(
                    Enumerable.Range(0, 40).Select(i => $"/part/{i}").ToArray(), timeoutMs: 60_000);

                int whole = responses.Count(r => r.Status == 200 && r.BodyLength == OneMiB.Length);
                Assert.True(whole == responses.Length,
                    $"{whole} of {responses.Length} responses arrived whole: the connection was closed at the backstop");
            });
        }

        runner.Test("h3 streamed (ioxide.http3): a response past the send-retention high-water completes", () =>
        {
            // The buffered path's capacity callback must not displace the streamed one: a writer
            // parked at the high-water is resumed by it.
            (string certPath, string keyPath) = TestCert.Ensure();
            var engine = TestServer.Own(new QuicEngine(certPath, keyPath, cidLength: 8, alpn: ["h3"]));

            const int Chunks = 320;
            (_, int udpPort) = TestServer.StartDatagram(
                onDatagram: null,
                quicFactory: engine.CreateFactory(),
                quicHandle: static conn => new Http3Connection(conn).RunAsync(
                    static async (_, writer) =>
                    {
                        writer.WriteHeaders(new Http3Response { Status = 200 });
                        for (int i = 0; i < Chunks; i++)
                        {
                            writer.GetSpan(64 * 1024)[..(64 * 1024)].Fill((byte)'x');
                            writer.Advance(64 * 1024);
                            await writer.FlushAsync();
                        }
                    }));

            using var client = new H3TestClient("127.0.0.1", udpPort);
            client.Connect();
            Assert.True(client.CompleteHandshake(timeoutMs: 5_000), "handshake did not complete");

            (int status, string body) = client.Get("/big", timeoutMs: 30_000);
            Assert.True(status == 200 && body.Length == Chunks * 64 * 1024,
                $"got status {status} and {body.Length} of {Chunks * 64 * 1024} bytes: the response stalled at the high-water");
        });

        foreach (string stack in new[] { "ioxide.http3", "nghttp3" })
        {
            string s = stack;

            foreach (int flush in new[] { 1_000, 4_000, 16_000, 50_000 })
            {
                int size = flush;

                runner.Test($"h3 streamed ({s}): responses in flushes of {size} bytes, past the send retention, arrive whole", () =>
                {
                    // Where the retention fills with the end of a chunk, nothing is left to send once there is room again,
                    // until the writer is told to go on.
                    using H3TestClient client = ConnectStreamed(s, (_, write) => WriteTotal(write, size));
                    (int status, string body) = client.Get("/", timeoutMs: 5_000);
                    Assert.True(status == 200 && body.Length == Total, $"alone: {body.Length} of {Total} bytes");

                    (int Status, long BodyLength)[] both = client.GetConcurrent(["/a", "/b"], timeoutMs: 5_000, TakeTurns);
                    Assert.True(both.All(r => r.Status == 200 && r.BodyLength == Total),
                        $"two at once: {both[0].BodyLength} and {both[1].BodyLength} of {Total} bytes");
                });
            }

            runner.Test($"h3 streamed ({s}): a response past the send retention ends while another one pauses", () =>
            {
                var never = new TaskCompletionSource();
                using H3TestClient client = ConnectStreamed(s, async (path, write) =>
                {
                    await WriteTotal(write, 4_000);
                    if (path == "/pauses")
                    {
                        await never.Task;
                    }
                });

                (int Status, long BodyLength) ends = client.GetConcurrent(["/pauses", "/ends"], timeoutMs: 5_000, TakeTurns, enough: 1)[1];
                Assert.True(ends.Status == 200 && ends.BodyLength == Total, $"{ends.BodyLength} of {Total} bytes");
            });
        }
    }

    private const int Total = 2_000_000;

    // RFC 9218: by default a server sends one response after the other. Browsers ask for some of theirs side by side.
    private static readonly (string, string)[] TakeTurns = [("priority", "u=3, i")];

    private static async Task WriteTotal(Func<int, Task> write, int size)
    {
        for (int i = 0; i < Total / size; i++)
        {
            await write(size);
        }
    }

    private static H3TestClient ConnectStreamed(string stack, Func<string, Func<int, Task>, Task> respond)
        => Connect(stack == "ioxide.http3"
            ? conn => new Http3Connection(conn).RunAsync(async (request, writer) =>
            {
                writer.WriteHeaders(new Http3Response { Status = 200 });
                await respond(Encoding.ASCII.GetString(request.Path.Span), async size =>
                {
                    writer.GetSpan(size)[..size].Fill((byte)'x');
                    writer.Advance(size);
                    await writer.FlushAsync();
                });
            })
            : conn => new Nghttp3Connection(conn).RunAsync(async (request, writer) =>
            {
                writer.WriteHeaders(new Nghttp3Response { Status = 200 });
                await respond(Encoding.ASCII.GetString(request.Path.Span), async size =>
                {
                    writer.GetSpan(size)[..size].Fill((byte)'x');
                    writer.Advance(size);
                    await writer.FlushAsync();
                });
            }),
            static options => options with { SendRetentionBytes = 256L << 10, SendRetentionCeilingBytes = 512L << 10 });

    private static H3TestClient Connect(string stack, byte[] body) => Connect(ServeBuffered(stack, body));

    private static H3TestClient Connect(Func<QuicConnection, Task> serve, Func<QuicOptions, QuicOptions>? options = null)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var engine = TestServer.Own(new QuicEngine(certPath, keyPath, cidLength: 8, alpn: ["h3"]));

        (_, int udpPort) = TestServer.StartDatagram(
            onDatagram: null,
            quicFactory: engine.CreateFactory(),
            quicHandle: serve,
            quicOptions: options);

        var client = new H3TestClient("127.0.0.1", udpPort);
        client.Connect();
        Assert.True(client.CompleteHandshake(timeoutMs: 5_000), "handshake did not complete");
        return client;
    }
}
