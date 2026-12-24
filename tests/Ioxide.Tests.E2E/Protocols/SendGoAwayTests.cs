using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Net;
using ioxide;
using ioxide.http2;
using ioxide.nghttp3;
using ioxide.ngtcp2;
using ioxide.timer;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// SendGoAway on both stacks, called as a host does that limits the requests of a connection, and as its remarks say: on
/// HTTP/2 behind an answer, on HTTP/3 ahead of one that is held back. With HttpClient at the other end, over TCP, TLS and
/// QUIC, and up to 40 requests at a time: it moves to a new connection, loses no request on the way, and closes the one it was
/// asked to leave. Then the bytes HTTP/3 sends; Http2SendGoAwayTests (Unit) has HTTP/2's.
/// </summary>
internal static class SendGoAwayTests
{
    // RFC 9114 5.2: the highest request stream id there can be, 2^62-4, so nothing is refused.
    private const ulong RefusesNothing = (1UL << 62) - 4;

    public static void Register(Runner runner)
    {
        foreach (string transport in new[] { "HTTP/2 over TCP", "HTTP/2 over TLS", "HTTP/3" })
        {
            foreach ((int limit, int atOnce, int each, int answerAfterMs) in new[] { (3, 40, 5, 50), (50, 40, 50, 0) })
            {
                (string over, int max, int callers, int calls, int delayMs) = (transport, limit, atOnce, each, answerAfterMs);
                string name = $"SendGoAway, {over}: HttpClient with {callers} requests at a time, {callers * calls} in all, asked to leave after {max} on a connection, loses no request and closes each connection it was asked to leave";
                runner.Test(name, () => Exchange(over, max, callers, calls, delayMs), skip: over == "HTTP/3" && !Http3ClientSupported());
            }
        }

        runner.Test("SendGoAway, HTTP/3: called after every answer, it sends one GOAWAY(2^62-4), the client's next requests are served and the connection stays open; Shutdown still sends its own after it, and SendGoAway none after that", () =>
        {
            Func<Task>? shutdown = null;
            int port = StartQuic((connection, reactor) =>
            {
                shutdown = async () =>
                {
                    await new ReactorSwitch(reactor);
                    connection.Shutdown();
                    connection.SendGoAway();   // an id above the last one would be nghttp3's assert, which ends the process
                };
                return connection.RunAsync(async (_, writer) =>
                {
                    await Answer(writer);
                    connection.SendGoAway();
                });
            });

            using var client = new RawH3Client("127.0.0.1", port);
            client.Connect();
            Assert.True(client.CompleteHandshake(timeoutMs: 5000), "handshake did not complete");
            for (int i = 0; i < 3; i++)
            {
                client.OpenRequestStream();
                client.Write(RawH3Client.RequestHeaders("GET"), fin: true);
                Assert.True(client.WaitForFin(timeoutMs: 5000), $"request {i + 1} was not answered");
            }
            client.WaitForReset(timeoutMs: 300);   // none comes: this only reads on
            Assert.True(!client.PeerClosed, "the server closed a connection its client still has open");
            Assert.Equal($"{RefusesNothing}", string.Join(", ", GoAways(client.Control)));

            Assert.True(client.WaitFor(shutdown!(), timeoutMs: 5000), "Shutdown did not return");
            client.WaitForReset(timeoutMs: 300);
            Assert.Equal($"{RefusesNothing}, {RefusesNothing}, 12", string.Join(", ", GoAways(client.Control)));
        });
    }

    // .NET speaks HTTP/3 through msquic, which a machine may not have.
    private static bool Http3ClientSupported() => OperatingSystem.IsLinux() && System.Net.Quic.QuicConnection.IsSupported;

    private static void Exchange(string transport, int limit, int callers, int calls, int answerAfterMs)
    {
        int asked = 0, left = 0;   // connections whose client was asked to leave, and those of them that have ended

        // What a host does with the call. The stacks' writers have no type in common.
        async Task Serve(Reactor reactor, Func<Func<Func<ValueTask>, ValueTask>, Task> run, Action sendGoAway)
        {
            bool holdsAnswer = transport == "HTTP/3";
            int served = 0;
            await run(async answer =>
            {
                if (answerAfterMs > 0)
                {
                    await new RingTimer(reactor).DelayAsync(answerAfterMs);   // so the GOAWAY goes out with requests in flight
                }
                bool ask = ++served == limit;
                if (ask && holdsAnswer)
                {
                    sendGoAway();
                    await new RingTimer(reactor).DelayAsync(5);
                }
                await answer();
                if (ask && !holdsAnswer)
                {
                    sendGoAway();
                }
                if (ask)
                {
                    Interlocked.Increment(ref asked);
                }
            });
            if (served >= limit)
            {
                Interlocked.Increment(ref left);
            }
        }

        int port = transport == "HTTP/3"
            ? StartQuic((connection, reactor) => Serve(reactor,
                handle => connection.RunAsync((_, writer) => handle(() => Answer(writer))), connection.SendGoAway))
            : StartTcp(transport == "HTTP/2 over TLS", (pipe, reactor) =>
            {
                var connection = new Http2Connection(pipe);
                return Serve(reactor, handle => connection.RunAsync((_, writer) => handle(() => Answer(writer))), connection.SendGoAway);
            });

        using var client = new HttpClient(new SocketsHttpHandler { SslOptions = { RemoteCertificateValidationCallback = (_, _, _, _) => true } })
        {
            DefaultRequestVersion = transport == "HTTP/3" ? HttpVersion.Version30 : HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Timeout = TimeSpan.FromSeconds(20),
        };
        string url = $"{(transport == "HTTP/2 over TCP" ? "http" : "https")}://127.0.0.1:{port}/";
        int failed = 0;
        string? firstFailure = null;
        Task[] running = [.. Enumerable.Range(0, callers).Select(async _ =>
        {
            for (int i = 0; i < calls; i++)
            {
                try
                {
                    Assert.Equal("answered", await client.GetStringAsync(url));
                }
                catch (Exception e)
                {
                    Interlocked.Increment(ref failed);
                    Interlocked.CompareExchange(ref firstFailure, e.GetBaseException().Message, null);
                }
            }
        })];

        Assert.True(Task.WaitAll(running, 60_000), "the requests were not all answered in time");
        Assert.True(failed == 0, $"{failed} of {callers * calls} requests failed, the first with: {firstFailure}");
        Assert.True(Volatile.Read(ref asked) > 0, "no client was asked to leave");

        // Well inside the read timeouts, 60 s, after which the server would have closed them.
        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref left) == Volatile.Read(ref asked), 10_000),
            $"{left} of the {asked} connections whose client was asked to leave have ended");
    }

    private static ValueTask Answer(Http2ResponseWriter writer)
    {
        writer.WriteHeaders(new Http2Response { Status = 200 });
        writer.Write("answered"u8);
        return writer.CompleteAsync();
    }

    private static ValueTask Answer(Nghttp3ResponseWriter writer)
    {
        writer.WriteHeaders(new Nghttp3Response { Status = 200 });
        writer.Write("answered"u8);
        return writer.CompleteAsync();
    }

    // The ids of the GOAWAY frames on a control stream, which starts with its type.
    private static List<ulong> GoAways(byte[] control)
    {
        var ids = new List<ulong>();
        ReadOnlySpan<byte> left = control;
        Assert.Equal(0UL, ReadVarint(ref left));
        while (!left.IsEmpty)
        {
            ulong type = ReadVarint(ref left);
            int length = (int)ReadVarint(ref left);
            ReadOnlySpan<byte> payload = left[..length];
            left = left[length..];
            if (type == 0x7)
            {
                ids.Add(ReadVarint(ref payload));
            }
        }
        return ids;
    }

    private static ulong ReadVarint(ref ReadOnlySpan<byte> from)
    {
        int length = 1 << (from[0] >> 6);
        Span<byte> value = stackalloc byte[8];
        value.Clear();
        from[..length].CopyTo(value[(8 - length)..]);
        value[8 - length] &= 0x3F;
        from = from[length..];
        return BinaryPrimitives.ReadUInt64BigEndian(value);
    }

    private static int StartQuic(Func<Nghttp3Connection, Reactor, Task> serve)
    {
        (string certificate, string key) = TestCert.Ensure();
        var engine = TestServer.Own(new QuicEngine(certificate, key, cidLength: 8, alpn: ["h3"]));
        return TestServer.StartDatagram(onDatagram: null, quicFactory: engine.CreateFactory(),
            quicHandle: conn => serve(new Nghttp3Connection(conn), conn.Reactor)).UdpPort;
    }

    // One reactor serving each connection over ioxide's TCP pipe, or its TLS one.
    private static int StartTcp(bool tls, Func<IDuplexPipe, Reactor, Task> serve)
    {
        TlsService? service = null;
        return TestServer.Start(async conn =>
        {
            if (!tls)
            {
                await serve(new TcpConnectionDualPipe(conn), conn.Reactor);
                return;
            }

            ioxide.tls.TlsSession session;
            try
            {
                session = await service!.AcceptAsync(conn);
            }
            catch (IOException)
            {
                return;   // the harness's readiness probe, which leaves without a handshake
            }
            await using var pipe = new TlsConnectionDualPipe(conn, session);
            await serve(pipe, conn.Reactor);
        }, tls ? reactor =>
        {
            (string certificate, string key) = TestCert.Ensure();
            service = TlsService.Start(reactor, new TlsOptions { CertificatePath = certificate, KeyPath = key, Alpn = ["h2"] });
        } : null);
    }
}
