using System.Diagnostics;
using System.Text;
using ioxide;
using ioxide.http3;
using ioxide.nghttp3;
using ioxide.ngtcp2;

namespace Ioxide.Tests;

/// <summary>
/// The credit both HTTP/3 stacks give for an upload whose handler takes a body reader: every byte once. One given twice
/// widens the client's window on the connection for good, and one never given narrows it until its uploads stop. Checked on a
/// transport that credits as the engine does: on arrival, unless the stream is paced, and then only what the stack asks for.
/// </summary>
internal static class H3CreditTests
{
    private const int Body = 3000;
    private static readonly byte[] Request = RawH3Client.RequestHeaders("POST");
    private static readonly byte[] Start = [.. RawH3Client.DataFrameHeader(Body), .. new byte[1000]];
    private static readonly byte[] Rest = new byte[Body - 1000];

    // An upload by packet, and in each what the engine hands over at a time: a STREAM frame. Late: the bytes of its body that no
    // packet with the end of its HEADERS brings, so its stream is paced by then.
    private static readonly (string How, byte[][][] Packets, int Late)[] Uploads =
    [
        ("its HEADERS on their own", [[Request], [Start], [Rest], [Trailers()]], Body),
        ("its HEADERS with some of its body", [[[.. Request, .. Start]], [Rest], [Trailers()]], Rest.Length),
        ("its HEADERS with some of its body, a frame each", [[Request, Start], [Rest], [Trailers()]], Rest.Length),
        ("the end of its HEADERS with some of its body", [[Request[..5]], [Request[5..], Start[..2], Start[2..]], [Rest, Trailers()]], Rest.Length),
        ("a frame to skip behind its body, cut in its header", [[Request], [Start], [Rest, [0x21]], [[10, .. new byte[4]], new byte[6]], [Trailers()]], Body),
        ("all of it in a packet", [[[.. Request, .. Start, .. Rest, .. Trailers()]]], 0),
        ("all of it in a packet, a frame each", [[Request, Start, Rest, Trailers()]], 0),
    ];

    public static void Register(Runner runner)
    {
        foreach (string stack in new[] { "ioxide.http3", "ioxide.nghttp3" })
        {
            foreach (bool reads in new[] { true, false })
            {
                runner.Test($"h3 credit ({stack}): every byte of an upload {(reads ? "that is read to its end" : "whose handler returned without reading")} is credited once, whatever its packets bring", () =>
                {
                    foreach ((string how, byte[][][] packets, _) in Uploads)
                    {
                        var quic = new CreditingQuic();
                        _ = Serve(stack, quic, reads);
                        quic.Deliver(packets);
                        Assert.True(quic.Credited == quic.Delivered, $"{how}: {quic.Credited} bytes were credited of {quic.Delivered}");
                    }
                });
            }

            runner.Test($"h3 credit ({stack}): what a handler has yet to read is not credited, but for what came with its HEADERS", () =>
            {
                foreach ((string how, byte[][][] packets, int late) in Uploads)
                {
                    var quic = new CreditingQuic();
                    var read = new TaskCompletionSource();
                    _ = Serve(stack, quic, reads: true, first: read.Task);
                    quic.Deliver(packets);
                    Assert.True(quic.Credited == quic.Delivered - late, $"{how}: {quic.Credited} bytes were credited of {quic.Delivered}, with {late} late ones unread");
                    read.SetResult();
                    Assert.True(quic.Credited == quic.Delivered, $"{how}: {quic.Credited} bytes were credited of {quic.Delivered}, all of them read");
                }
            });

            // As when a packet also makes room to send: a handler that waited for it runs on before the stack is woken for the body.
            runner.Test($"h3 credit ({stack}): what is queued of an upload when its handler ends is credited once", () =>
            {
                foreach ((string how, byte[][][] packets, _) in Uploads)
                {
                    for (int last = 1; last < packets.Length; last++)
                    {
                        var quic = new CreditingQuic();
                        var end = new TaskCompletionSource();
                        _ = Serve(stack, quic, reads: false, first: end.Task);
                        quic.Deliver(packets, beforeWake: packet => { if (packet == last) end.SetResult(); });
                        Assert.True(quic.Credited == quic.Delivered, $"{how}, its handler ended with packet {last} queued: {quic.Credited} bytes were credited of {quic.Delivered}");
                    }
                }
            });

            if (stack == "ioxide.http3")   // the other ends the connection
            {
                runner.Test($"h3 credit ({stack}): an upload that is refused is credited once, with what its packet brings behind that", () =>
                {
                    var quic = new CreditingQuic();
                    _ = Serve(stack, quic, reads: true);
                    quic.Deliver([[RawH3Client.RequestHeaders("POST", "3000")], [Start], [Rest, Start, Rest], [Trailers()]]);
                    Assert.True(quic.Reset == 0, "control: a body past its content-length was not refused");
                    Assert.True(quic.Credited == quic.Delivered, $"{quic.Credited} bytes were credited of {quic.Delivered}");
                });
            }

            // By a client that knows only what it may send, past a window of it: what is credited twice makes that more, and what
            // is never credited stops the uploads.
            foreach ((bool reads, int body) in new[] { (true, 1000), (true, 5000), (false, 5000) })
            {
                runner.Test($"h3 credit ({stack}): 1,200 uploads of {body} bytes, {(reads ? "read" : "answered unread")}, leave a connection's window as it was", () =>
                {
                    (string certPath, string keyPath) = TestCert.Ensure();
                    var engine = TestServer.Own(new QuicEngine(certPath, keyPath, cidLength: 8, alpn: ["h3"]));
                    (_, int udpPort) = TestServer.StartDatagram(onDatagram: null, quicFactory: engine.CreateFactory(), quicHandle: conn => Serve(stack, conn, reads));
                    using var client = new CreditProbeClient("127.0.0.1", udpPort);
                    client.Connect("h3");
                    Assert.True(client.CompleteHandshake(timeoutMs: 5000), "handshake did not complete");

                    byte[] upload = [.. Request, .. RawH3Client.DataFrameHeader(body), .. new byte[body]];
                    ulong window = client.Window, widest = window, widestLater = 0;
                    for (int sent = 0; sent < 1200; sent++)
                    {
                        long stream = client.TryOpenBidi();
                        Assert.True(stream >= 0 && client.TrySendAll(stream, upload, timeoutMs: 10_000), $"upload {sent} was not taken");
                        bool answered = false;
                        for (var waited = Stopwatch.StartNew(); !answered && waited.Elapsed < TimeSpan.FromSeconds(10);)
                        {
                            client.Pump(waitMs: 1);
                            client.TryGetEcho(stream, out _, out _, out answered);
                        }
                        Assert.True(answered, $"upload {sent} was not answered");
                        widest = Math.Max(widest, client.Window);
                        widestLater = sent < 600 ? 0 : Math.Max(widestLater, client.Window);
                    }
                    Assert.Equal(window, widest);
                    // Smaller by less than one upload, which can be on its way when the server opens the window.
                    Assert.True(widestLater + (ulong)upload.Length > window, $"a window of {window} bytes was {widestLater} at most in the second half of the uploads");
                });
            }
        }
    }

    private static Task Serve(string stack, QuicConnection quic, bool reads, Task? first = null)
        => stack == "ioxide.http3"
            ? new Http3Connection(quic).RunAsync(async (_, body) =>
            {
                await (first ?? Task.CompletedTask);
                while (reads && !(await body.ReadAsync()).IsEmpty) { }
                return new Http3Response { Status = 200 };
            })
            : new Nghttp3Connection(quic).RunAsync(async (_, body) =>
            {
                await (first ?? Task.CompletedTask);
                while (reads && !(await body.ReadAsync()).IsEmpty) { }
                return new Nghttp3Response { Status = 200 };
            });

    // A HEADERS frame of one field, x-trailer, as a literal with a literal name.
    private static byte[] Trailers()
        => [0x01, 2 + 2 + 9 + 1 + 20, 0x00, 0x00, 0x27, 0x02, .. "x-trailer"u8, 20, .. Encoding.ASCII.GetBytes(new string('v', 20))];

    private sealed class CreditingQuic : QuicConnection
    {
        private readonly HashSet<long> _paced = [];
        private long _nextUni = 3;

        public long Delivered { get; private set; }

        public long Credited { get; private set; }

        /// <summary>The stream the stack has reset.</summary>
        public long? Reset { get; private set; }

        public CreditingQuic() => NegotiatedProtocol = "h3";

        /// <summary>The request stream, to its end: the stack is woken once a packet, whatever it brings.</summary>
        public void Deliver(byte[][][] packets, Action<int>? beforeWake = null)
        {
            for (int i = 0; i < packets.Length; i++)
            {
                byte[][] packet = packets[i];
                foreach (byte[] frame in packet)
                {
                    Delivered += frame.Length;
                    Credited += _paced.Contains(0) ? 0 : frame.Length;
                    Assert.True(EnqueueStreamData(0, frame, fin: packet == packets[^1] && frame == packet[^1]), "the recv ring refused the bytes");
                }
                beforeWake?.Invoke(i);
                SignalDataArrived();
            }
        }

        public override void SetStreamPaced(long streamId, bool paced) => _ = paced ? _paced.Add(streamId) : _paced.Remove(streamId);

        public override void ConsumeStreamData(long streamId, long bytes) => Credited += bytes;

        public override void ResetStream(long streamId, ulong applicationErrorCode) => Reset = streamId;

        public override long OpenUniStream() => (_nextUni += 4) - 4;

        public override void SendStream(long streamId, ReadOnlySpan<byte> data, bool fin) { }
        public override void OnDatagram(ReadOnlySpan<byte> payload, byte tos) { }
        public override long GetNextTimeout(long nowMs) => long.MaxValue;
        public override void OnTimer(long nowMs) { }
        public override void OnEvicted(QuicEvictReason reason) { }
    }
}
