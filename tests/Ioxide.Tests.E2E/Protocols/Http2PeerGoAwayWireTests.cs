using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using ioxide;
using ioxide.http2;
using ioxide.timer;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// A client's GOAWAY(NO_ERROR) over a real socket, on ioxide's own TCP and TLS pipes: the sequence of #687, a GET and
/// then the GOAWAY, as Go's ClientConn.Shutdown sends them, its handler answering 300 ms later. Http2PeerGoAwayTests
/// (Unit) has the cases around it over StrictClient, whose input is a default Pipe. Over any pipe the server reads on,
/// dropping what the client sends, until its GOAWAY is out, then completes its output, and lets the connection go at the
/// client's next frame. On ioxide's pipes the completion is the FIN, over TLS behind a close_notify, and a cancel, which
/// would abort the connection (#673, #716) and cut what is still being sent, is not used.
/// The reactor then drops what the client sends and closes the connection ReadTimeoutMs after the FIN, unless the client
/// closes first: one that closes once it has its answers, as Go's does, and one that keeps sending after the FIN are
/// both served. A client still reading the answer by then is reset if it sends anything, such as credit; a silent one,
/// or one with ReadTimeoutMs 0, gets it all. The answers that go out with the GOAWAY arrive whole: two finished
/// together, 1 MiB and a small one, to a client that reads late, and 8 MiB to a client reading in silence or crediting
/// what it reads, every 16 KiB or every 512 KiB, and every 16 KiB after a close inside the read pass. Each runs over TCP,
/// TLS, and kTLS send and both ways where the kernel has its tls module. Over TLS a close_notify comes between the GOAWAY
/// and the FIN, also behind 8 MiB, and after the server's own GOAWAY for a connection error.
/// </summary>
internal static class Http2PeerGoAwayWireTests
{
    private const byte DataType = 0x0, HeadersType = 0x1, SettingsType = 0x4, PingType = 0x6, GoAwayType = 0x7, WindowUpdateType = 0x8;
    private const byte EndStream = 0x1, EndHeaders = 0x4, Ack = 0x1;

    private const int LargeBody = 8 << 20;

    private const int FirstBody = 1 << 20;

    private static readonly byte[] Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray();

    // :method GET, :scheme http, :path /, and an :authority, as clients send one.
    private static readonly byte[] GetBlock = [0x82, 0x86, 0x84, 0x01, 9, .. "a.example"u8.ToArray()];

    public static void Register(Runner runner)
    {
        bool ktls = Sidecars.KtlsAvailable();
        (string Over, bool Tls, bool KernelTx, bool KernelRx, bool Skip)[] transports =
        [
            ("TCP", false, false, false, false),
            ("TLS", true, false, false, false),
            ("kTLS send", true, true, false, !ktls),
            ("kTLS both ways", true, true, true, !ktls),
        ];
        foreach ((string over, bool tls, bool kernelTx, bool kernelRx, bool skip) in transports)
        {

            runner.Test($"h2 GOAWAY over {over}: a request in flight at the client's GOAWAY(NO_ERROR) is answered whole, the server's GOAWAY(1, NO_ERROR) follows, and the connection ends at the client's close", () =>
            {
                GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: 300);
                using WireClient client = WireClient.Connect(server.Port, tls);
                client.Send([.. Preface, .. Frame(SettingsType, 0, 0, []), .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock), .. GoAwayFrame(0, 0)]);

                Seen seen = client.ReadUntilGoAway(5_000);
                Assert.Equal("HEADERS 0x4, DATA 0x1", seen.Stream1);
                Assert.Equal("answered", seen.Body);
                Assert.Equal("GOAWAY 1 0x0", seen.GoAway);

                long closedAt = server.Clock.ElapsedMilliseconds;
                client.CloseSend();   // a client that sent GOAWAY closes once it has its answers
                Assert.True(server.Ended.Task.Wait(3_000), "the connection did not end at the client's close");
                Console.WriteLine($"   the server's GOAWAY {seen.GoAwayAtMs} ms after the client's, the end {server.Ended.Task.Result - closedAt} ms after the client's close");
            }, skip);

            runner.Test($"h2 GOAWAY over {over}: a GOAWAY(NO_ERROR) that finds nothing in flight gets the server's GOAWAY, and the server ends the connection at once", () =>
            {
                GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: 0);
                using WireClient client = WireClient.Connect(server.Port, tls);
                client.Send([.. Preface, .. Frame(SettingsType, 0, 0, []), .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock)]);
                Assert.Equal("answered", client.ReadUntilEnd(1, 5_000));

                client.Send(GoAwayFrame(0, 0));
                Seen seen = client.ReadUntilGoAway(5_000);
                Assert.Equal("GOAWAY 1 0x0", seen.GoAway);
                long endedAfter = client.WaitForEnd(3_000);
                Assert.True(endedAfter >= 0, "the server kept the connection open after its GOAWAY, with nothing in flight");
            }, skip);

            runner.Test($"h2 GOAWAY over {over}: once its last answer is out the server ends the connection itself, the client staying connected", () =>
            {
                GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: 300);
                using WireClient client = WireClient.Connect(server.Port, tls);
                client.Send([.. Preface, .. Frame(SettingsType, 0, 0, []), .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock), .. GoAwayFrame(0, 0)]);

                Seen seen = client.ReadUntilGoAway(5_000);
                Assert.Equal("answered", seen.Body);
                Assert.Equal("GOAWAY 1 0x0", seen.GoAway);

                // The answer is sent outside a read pass, so the read loop is parked on a read when the connection
                // closes: the server completes its output once its GOAWAY is out, a FIN, rather than cancel that read,
                // which would abort the connection (#673, #716).
                long endedAfter = client.WaitForEnd(3_000);
                Assert.True(endedAfter >= 0, "the server kept the connection open after its GOAWAY, its last stream answered");
            }, skip);

            runner.Test($"h2 GOAWAY over {over}: two answers finished together after the client's GOAWAY(NO_ERROR), 1 MiB and a small one, both arrive whole to a client that reads late, the server's GOAWAY(3, NO_ERROR) follows, and the server ends the connection", () =>
            {
                // One timer wait wakes both handlers, so both answers are written in one reactor turn, outside a read
                // pass. The client's windows are open, and it reads nothing until 500 ms after that, so the first
                // answer's flush still waits when the connection closes, with the second answer and the GOAWAY queued
                // behind it.
                GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: 300, firstBodyBytes: FirstBody);
                using WireClient client = WireClient.Connect(server.Port, tls);
                byte[] settings = new byte[6];
                BinaryPrimitives.WriteUInt16BigEndian(settings, 0x4);   // SETTINGS_INITIAL_WINDOW_SIZE
                BinaryPrimitives.WriteUInt32BigEndian(settings.AsSpan(2), int.MaxValue);
                client.Send([.. Preface, .. Frame(SettingsType, 0, 0, settings), .. WindowUpdateFrame(0, int.MaxValue - 65535),
                    .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock), .. Frame(HeadersType, EndHeaders | EndStream, 3, GetBlock),
                    .. GoAwayFrame(0, 0)]);
                Thread.Sleep(800);

                Received received = client.ReadToEnd(20_000);
                Assert.True(received.Whole(1, FirstBody) && received.Answered(3, "answered"), $"an answer did not arrive whole: {received}");
                Assert.Equal("GOAWAY 3 0x0", received.GoAway);
                Assert.True(received.EndedSoonAfterGoAway, $"the server did not end the connection after its GOAWAY: {received}");
            }, skip);

            // h2 clients credit what they read as they go (Go's every 4 KiB): every 16 KiB, an 8 MiB answer draws 512
            // WINDOW_UPDATEs, far more than the connection's receive queue holds (RecvQueueEntries) unless they are read.
            foreach (int every in new[] { 0, 16 * 1024, 512 * 1024 })
            {
                int step = every;
                string reader = step == 0 ? "a client reading in silence" : $"a client crediting every {step / 1024} KiB it reads";
                runner.Test($"h2 GOAWAY over {over}: an 8 MiB answer after the client's GOAWAY(NO_ERROR) arrives whole to {reader}, the server's GOAWAY(1, NO_ERROR) follows, and the server ends the connection", () =>
                {
                    // The client's windows are open as far as they go, so the whole answer and the GOAWAY are written at
                    // once, outside a read pass, and their flush waits for the client to read.
                    GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: 300, bodyBytes: LargeBody);
                    using WireClient client = WireClient.Connect(server.Port, tls);
                    byte[] settings = new byte[6];
                    BinaryPrimitives.WriteUInt16BigEndian(settings, 0x4);   // SETTINGS_INITIAL_WINDOW_SIZE
                    BinaryPrimitives.WriteUInt32BigEndian(settings.AsSpan(2), int.MaxValue);
                    client.Send([.. Preface, .. Frame(SettingsType, 0, 0, settings), .. WindowUpdateFrame(0, int.MaxValue - 65535),
                        .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock), .. GoAwayFrame(0, 0)]);

                    Received received = client.ReadToEnd(20_000, creditEvery: step);
                    Assert.True(received.Whole(1, LargeBody), $"the answer did not arrive whole: {received}");
                    Assert.Equal("GOAWAY 1 0x0", received.GoAway);
                    Assert.True(received.EndedSoonAfterGoAway, $"the server did not end the connection after its GOAWAY: {received}");
                }, skip);
            }

            runner.Test($"h2 GOAWAY over {over}: an 8 MiB answer written in the read pass of the client's GOAWAY(NO_ERROR) arrives whole to a client crediting every 16 KiB it reads, the server's GOAWAY(1, NO_ERROR) follows, and the server ends the connection", () =>
            {
                // The handler answers at once, so the answer and the close come inside the read pass that reads the request
                // and the GOAWAY: the read loop has to read on after that close too, or the credit fills the receive queue.
                GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: 0, bodyBytes: LargeBody);
                using WireClient client = WireClient.Connect(server.Port, tls);
                byte[] settings = new byte[6];
                BinaryPrimitives.WriteUInt16BigEndian(settings, 0x4);   // SETTINGS_INITIAL_WINDOW_SIZE
                BinaryPrimitives.WriteUInt32BigEndian(settings.AsSpan(2), int.MaxValue);
                client.Send([.. Preface, .. Frame(SettingsType, 0, 0, settings), .. WindowUpdateFrame(0, int.MaxValue - 65535),
                    .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock), .. GoAwayFrame(0, 0)]);

                Received received = client.ReadToEnd(20_000, creditEvery: 16 * 1024);
                Assert.True(received.Whole(1, LargeBody), $"the answer did not arrive whole: {received}");
                Assert.Equal("GOAWAY 1 0x0", received.GoAway);
                Assert.True(received.EndedSoonAfterGoAway, $"the server did not end the connection after its GOAWAY: {received}");
            }, skip);

            // The server's own GOAWAY ends the connection as its answer to the client's does: over TLS the pipe's dispose makes the close_notify.
            runner.Test($"h2 GOAWAY over {over}: a connection error ends with the server's GOAWAY(1, PROTOCOL_ERROR), then {(tls ? "its close_notify, then " : "")}the FIN", () =>
            {
                GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: 0);
                using WireClient client = WireClient.Connect(server.Port, tls, rawTls: tls);
                client.Send([.. Preface, .. Frame(SettingsType, 0, 0, []), .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock)]);
                Assert.Equal("answered", client.ReadUntilEnd(1, 5_000));

                client.Send(Frame(DataType, 0, 0, new byte[4]));   // DATA on stream 0: a connection error (RFC 9113 6.1)
                Received received = client.ReadToEnd(10_000);
                Assert.True(received.GoAway == "GOAWAY 1 0x1" && received.EndedSoonAfterGoAway, $"no GOAWAY(PROTOCOL_ERROR), or no clean end after it: {received}");
                if (tls)
                {
                    Assert.True(client.Raw!.CloseNotify, $"the connection ended without a close_notify: {received}");
                    Assert.True(client.Raw.FinFollows(3_000), "no FIN after the close_notify");
                }
                Assert.True(server.Ended.Task.Wait(3_000), "the handler did not end after the connection error");
            }, skip);

            if (tls)
            {
                runner.Test($"h2 GOAWAY over {over}: the server's GOAWAY is followed by its close_notify, then the FIN", () =>
                {
                    GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: 300);
                    using WireClient client = WireClient.Connect(server.Port, tls, rawTls: true);
                    client.Send([.. Preface, .. Frame(SettingsType, 0, 0, []), .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock), .. GoAwayFrame(0, 0)]);

                    Received received = client.ReadToEnd(20_000);
                    Assert.True(received.Answered(1, "answered") && received.GoAway == "GOAWAY 1 0x0" && received.EndedCleanly, $"not answered, or no clean end: {received}");
                    Assert.True(client.Raw!.CloseNotify, $"the connection ended without a close_notify: {received}");
                    Assert.True(client.Raw.FinFollows(3_000), "no FIN after the close_notify");
                }, skip);

                runner.Test($"h2 GOAWAY over {over}: after an 8 MiB answer to a client that reads late, the close_notify comes whole, after the whole answer and the GOAWAY, then the FIN", () =>
                {
                    // The client reads nothing for 800 ms, so the server's send buffer is full when the close_notify goes out.
                    GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: 300, bodyBytes: LargeBody);
                    using WireClient client = WireClient.Connect(server.Port, tls, rawTls: true);
                    byte[] settings = new byte[6];
                    BinaryPrimitives.WriteUInt16BigEndian(settings, 0x4);   // SETTINGS_INITIAL_WINDOW_SIZE
                    BinaryPrimitives.WriteUInt32BigEndian(settings.AsSpan(2), int.MaxValue);
                    client.Send([.. Preface, .. Frame(SettingsType, 0, 0, settings), .. WindowUpdateFrame(0, int.MaxValue - 65535),
                        .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock), .. GoAwayFrame(0, 0)]);
                    Thread.Sleep(800);

                    Received received = client.ReadToEnd(20_000);
                    Assert.True(received.Whole(1, LargeBody) && received.GoAway == "GOAWAY 1 0x0" && received.EndedCleanly, $"not whole, or no clean end: {received}");
                    Assert.True(client.Raw!.CloseNotify, $"the connection ended without a close_notify, or in a record: {received}");
                    Assert.True(client.Raw.FinFollows(3_000), "no FIN after the close_notify");
                }, skip, timeoutMs: 60_000);
            }

            foreach (bool closeInPass in new[] { false, true })
            {
                bool inPass = closeInPass;
                runner.Test($"h2 GOAWAY over {over}: a client that keeps sending after the server's GOAWAY and FIN, a PING every 250 ms, and never closes, is let go ReadTimeoutMs after the FIN, the close {(inPass ? "inside" : "outside")} a read pass", () =>
                {
                    // ReadTimeoutMs bounds how long a client has to close after the server's FIN, whatever it sends: the stack
                    // ends at the client's next frame, and the reactor drops what follows and closes the connection then.
                    const int ReadTimeoutMs = 2_000;
                    GoAwayServer server = GoAwayServer.Start(tls, kernelTx, kernelRx, answerAfterMs: inPass ? 0 : 300, readTimeoutMs: ReadTimeoutMs);
                    using WireClient client = WireClient.Connect(server.Port, tls);
                    client.Send([.. Preface, .. Frame(SettingsType, 0, 0, []), .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock), .. GoAwayFrame(0, 0)]);
                    Received received = client.ReadToEnd(10_000);
                    Assert.True(received.Answered(1, "answered") && received.GoAway == "GOAWAY 1 0x0" && received.EndedCleanly, $"not answered, or no clean end: {received}");

                    var sinceFin = Stopwatch.StartNew();
                    long refusedAt = -1;
                    while (sinceFin.ElapsedMilliseconds < 3 * ReadTimeoutMs)
                    {
                        if (!client.TrySend(Frame(PingType, 0, 0, new byte[8])))
                        {
                            refusedAt = sinceFin.ElapsedMilliseconds;
                            break;
                        }
                        Thread.Sleep(250);
                    }
                    Console.WriteLine($"   a PING was refused {refusedAt} ms after the FIN; the handler {(server.Ended.Task.IsCompleted ? "had ended" : "still ran")}");
                    Assert.True(refusedAt >= 0, $"the connection was still open {3 * ReadTimeoutMs} ms after the server's FIN, its client sending PINGs");
                    Assert.True(refusedAt is >= ReadTimeoutMs - 500 and < ReadTimeoutMs + 2_000, $"the connection ended {refusedAt} ms after the server's FIN, not about ReadTimeoutMs ({ReadTimeoutMs} ms) after it");
                    Assert.True(server.Ended.Task.IsCompleted, "the handler still ran when the connection ended");
                }, skip, timeoutMs: 30_000);
            }
        }
    }

    private static byte[] Frame(byte type, byte flags, int streamId, ReadOnlySpan<byte> payload)
    {
        byte[] frame = new byte[9 + payload.Length];
        frame[0] = (byte)(payload.Length >> 16);
        frame[1] = (byte)(payload.Length >> 8);
        frame[2] = (byte)payload.Length;
        frame[3] = type;
        frame[4] = flags;
        BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(5), streamId);
        payload.CopyTo(frame.AsSpan(9));
        return frame;
    }

    private static byte[] GoAwayFrame(int lastStreamId, uint error)
    {
        byte[] payload = new byte[8];
        BinaryPrimitives.WriteInt32BigEndian(payload, lastStreamId);
        BinaryPrimitives.WriteUInt32BigEndian(payload.AsSpan(4), error);
        return Frame(GoAwayType, 0, 0, payload);
    }

    private static byte[] WindowUpdateFrame(int streamId, int increment)
    {
        byte[] payload = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(payload, increment);
        return Frame(WindowUpdateType, 0, streamId, payload);
    }

    /// <summary>What a client saw up to the server's GOAWAY: stream 1's frames by their flags, its body, the GOAWAY.</summary>
    private sealed record Seen(string Stream1, string Body, string GoAway, long GoAwayAtMs);

    /// <summary>What a client read to the connection's end: each stream's body and whether it ended, the server's GOAWAY.</summary>
    private sealed class Received
    {
        public Dictionary<int, (long Length, bool Ended, string Head)> Streams { get; } = [];

        public string? GoAway { get; set; }

        public bool Ended { get; set; }

        /// <summary>The read that saw the end failed: a reset, or over TLS a fault. Not the end the PR's close makes.</summary>
        public bool Reset { get; set; }

        /// <summary>The connection ended with a FIN, over TLS after a close_notify, not a reset.</summary>
        public bool EndedCleanly => Ended && !Reset;

        /// <summary>From the server's GOAWAY to the connection's end, or -1.</summary>
        public long EndedAfterGoAwayMs { get; set; } = -1;

        // Well before the server's read timeout (10 s), which would end the connection too.
        public bool EndedSoonAfterGoAway => EndedCleanly && GoAway is not null && EndedAfterGoAwayMs is >= 0 and < 3_000;

        public bool Answered(int streamId, string body)
            => Streams.TryGetValue(streamId, out var stream) && stream.Ended && stream.Length == body.Length && stream.Head == body;

        public bool Whole(int streamId, long length)
            => Streams.TryGetValue(streamId, out var stream) && stream.Ended && stream.Length == length;

        public override string ToString()
            => string.Join("; ", Streams.OrderBy(s => s.Key).Select(s => $"stream {s.Key}: {s.Value.Length} bytes, {(s.Value.Ended ? "END_STREAM" : "no END_STREAM")}"))
               + $"; {GoAway ?? "no GOAWAY from the server"}; {(Ended ? $"connection ended{(Reset ? " by a reset" : "")}{(EndedAfterGoAwayMs >= 0 ? $" {EndedAfterGoAwayMs} ms after the GOAWAY" : "")}" : "connection open")}";
    }

    /// <summary>
    /// One reactor serving ioxide.http2 over TCP or ioxide's TLS, its handler answering after a delay. The requests of a
    /// connection wait on one delay, so their answers are written in one reactor turn. The harness stops it once the
    /// test is over.
    /// </summary>
    private sealed class GoAwayServer
    {
        public int Port { get; private set; }

        /// <summary>When the connection that served a request ended, on <see cref="Clock"/>.</summary>
        public TaskCompletionSource<long> Ended { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Stopwatch Clock { get; } = Stopwatch.StartNew();

        public static GoAwayServer Start(bool tls, bool kernelTx, bool kernelRx, int answerAfterMs, int bodyBytes = 0, int firstBodyBytes = 0,
            int readTimeoutMs = 10_000)
        {
            var server = new GoAwayServer();
            TlsService? service = null;
            var config = new ServerConfig
            {
                RecvBufferSize = 4096,
                RecvSlots = 256,
                Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = readTimeoutMs },
            };
            byte[]? body = bodyBytes > 0 ? new byte[bodyBytes] : null;
            byte[]? first = firstBodyBytes > 0 ? new byte[firstBodyBytes] : null;   // stream 1's answer, if not body's

            (int port, _, _) = TestServer.StartConfigured(async conn =>
            {
                Reactor reactor = conn.Reactor;
                var timer = new RingTimer(reactor);
                bool served = false;   // the harness's readiness probe connects too, and asks nothing
                Task? answerAt = null;
                async Task Delay() => await timer.DelayAsync(answerAfterMs);   // a handler waiting on a database
                Func<Http2Request, ValueTask<Http2Response>> handler = async request =>
                {
                    served = true;
                    if (answerAfterMs > 0)
                    {
                        await (answerAt ??= Delay());
                    }
                    if (first is not null && request.StreamId == 1)
                    {
                        return new Http2Response { Body = first };
                    }
                    return body is null ? Http2Response.Text("answered") : new Http2Response { Body = body };
                };

                try
                {
                    if (tls)
                    {
                        ioxide.tls.TlsSession session;
                        try
                        {
                            session = await service!.AcceptAsync(conn);
                        }
                        catch (IOException)
                        {
                            return;   // the readiness probe, which leaves without a handshake
                        }
                        await using var pipe = new TlsConnectionDualPipe(conn, session);
                        await new Http2Connection(pipe).RunAsync(handler);
                    }
                    else
                    {
                        await new Http2Connection(conn).RunAsync(handler);
                    }
                }
                finally
                {
                    if (served)
                    {
                        server.Ended.TrySetResult(server.Clock.ElapsedMilliseconds);
                    }
                }
            }, config, tls ? reactor =>
            {
                (string certificate, string key) = TestCert.Ensure();
                service = TlsService.Start(reactor, new TlsOptions
                {
                    CertificatePath = certificate, KeyPath = key, Alpn = ["h2"], KernelTx = kernelTx, KernelRx = kernelRx,
                });
            } : null);

            server.Port = port;
            return server;
        }
    }

    /// <summary>A raw HTTP/2 client over a socket, or over an SslStream on it, reading frames against deadlines.</summary>
    private sealed class WireClient : IDisposable
    {
        private readonly Socket _socket;
        private readonly Stream _stream;
        private readonly List<byte> _in = [];
        private readonly byte[] _buffer = new byte[64 * 1024];
        private Task<int>? _pending;
        private bool _ended;
        private bool _reset;   // the read that saw the end failed: a reset, or over TLS a fault

        // Since the last Send.
        private readonly Stopwatch _clock = new();

        private WireClient(Socket socket, Stream stream)
        {
            _socket = socket;
            _stream = stream;
            Raw = stream as RawTlsStream;
        }

        /// <summary>Over BoringSSL (<see cref="Connect"/> with <c>rawTls</c>): what tells a close_notify from a bare end.</summary>
        public RawTlsStream? Raw { get; }

        public static WireClient Connect(int port, bool tls, bool rawTls = false)
        {
            if (tls && rawTls)
            {
                RawTlsStream raw = RawTlsStream.Connect(port, alpn: "h2");
                return new WireClient(raw.Socket, raw);
            }

            var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            socket.Connect(IPAddress.Loopback, port);
            Stream stream = new NetworkStream(socket, ownsSocket: false);
            if (tls)
            {
                var ssl = new SslStream(stream, leaveInnerStreamOpen: false);
                ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
                {
                    TargetHost = "localhost",
                    ApplicationProtocols = [SslApplicationProtocol.Http2],
                    RemoteCertificateValidationCallback = (_, _, _, _) => true,
                });
                Assert.True(ssl.NegotiatedApplicationProtocol == SslApplicationProtocol.Http2, "ALPN did not settle on h2");
                stream = ssl;
            }
            return new WireClient(socket, stream);
        }

        public void Send(byte[] bytes)
        {
            _clock.Restart();
            _stream.Write(bytes);
            _stream.Flush();
        }

        /// <summary>The client's side closed: close_notify first over TLS, then the TCP FIN.</summary>
        public void CloseSend()
        {
            if (_stream is SslStream ssl)
            {
                ssl.ShutdownAsync().GetAwaiter().GetResult();
            }
            _socket.Shutdown(SocketShutdown.Send);
        }

        /// <summary>Frames up to the server's GOAWAY, its SETTINGS acknowledged as a client does.</summary>
        public Seen ReadUntilGoAway(int timeoutMs)
        {
            var shape = new List<string>();
            var body = new List<byte>();
            while (true)
            {
                (byte Type, byte Flags, int StreamId, byte[] Payload)? frame = Next(timeoutMs);
                Assert.True(frame is not null, $"the connection ended before the server's GOAWAY: [{string.Join(", ", shape)}]");
                (byte type, byte flags, int streamId, byte[] payload) = frame!.Value;

                if (type == SettingsType && (flags & Ack) == 0)
                {
                    _stream.Write(Frame(SettingsType, Ack, 0, []));
                    _stream.Flush();
                }
                else if (type == GoAwayType)
                {
                    string goAway = $"GOAWAY {BinaryPrimitives.ReadUInt32BigEndian(payload) & 0x7FFFFFFF} 0x{BinaryPrimitives.ReadUInt32BigEndian(payload.AsSpan(4)):x}";
                    return new Seen(string.Join(", ", shape), Encoding.ASCII.GetString(body.ToArray()), goAway, _clock.ElapsedMilliseconds);
                }
                else if (streamId == 1)
                {
                    shape.Add($"{(type == HeadersType ? "HEADERS" : type == DataType ? "DATA" : $"type {type}")} 0x{flags:x}");
                    if (type == DataType)
                    {
                        body.AddRange(payload);
                    }
                }
            }
        }

        /// <summary>The body of a stream, read to its END_STREAM.</summary>
        public string ReadUntilEnd(int streamId, int timeoutMs)
        {
            var body = new List<byte>();
            while (true)
            {
                (byte Type, byte Flags, int StreamId, byte[] Payload)? frame = Next(timeoutMs);
                Assert.True(frame is not null, "the connection ended before the answer");
                (byte type, byte flags, int id, byte[] payload) = frame!.Value;
                if (type == SettingsType && (flags & Ack) == 0)
                {
                    _stream.Write(Frame(SettingsType, Ack, 0, []));
                    _stream.Flush();
                }
                if (id == streamId && type == DataType)
                {
                    body.AddRange(payload);
                }
                if (id == streamId && (type == DataType || type == HeadersType) && (flags & EndStream) != 0)
                {
                    return Encoding.ASCII.GetString(body.ToArray());
                }
            }
        }

        /// <summary>
        /// Frames until the server ends the connection, or until the time given is up. With <paramref name="creditEvery"/>
        /// the client gives back credit for what it has read, on the connection and the stream, each time that much has
        /// come in, as an h2 client does, at its own pace.
        /// </summary>
        public Received ReadToEnd(int timeoutMs, int creditEvery = 0)
        {
            var received = new Received();
            long deadline = Environment.TickCount64 + timeoutMs;
            long uncredited = 0;
            Stopwatch? sinceGoAway = null;
            while (true)
            {
                (byte Type, byte Flags, int StreamId, byte[] Payload)? frame;
                try
                {
                    frame = Next((int)(deadline - Environment.TickCount64));
                }
                catch (TimeoutException)
                {
                    Console.WriteLine($"   saw: {received}");
                    return received;
                }
                if (frame is null)
                {
                    received.Ended = true;
                    received.Reset = _reset;
                    received.EndedAfterGoAwayMs = sinceGoAway?.ElapsedMilliseconds ?? -1;
                    Console.WriteLine($"   saw: {received}");
                    return received;
                }

                (byte type, byte flags, int streamId, byte[] payload) = frame.Value;
                if (type == SettingsType && (flags & Ack) == 0)
                {
                    TrySend(Frame(SettingsType, Ack, 0, []));
                }
                else if (type == GoAwayType)
                {
                    received.GoAway = $"GOAWAY {BinaryPrimitives.ReadUInt32BigEndian(payload) & 0x7FFFFFFF} 0x{BinaryPrimitives.ReadUInt32BigEndian(payload.AsSpan(4)):x}";
                    sinceGoAway = Stopwatch.StartNew();
                }
                else if (streamId != 0 && (type == DataType || type == HeadersType))
                {
                    (long length, bool ended, string head) = received.Streams.GetValueOrDefault(streamId, (0, false, ""));
                    if (type == DataType)
                    {
                        if (head.Length < 64)
                        {
                            head += Encoding.ASCII.GetString(payload.AsSpan(0, Math.Min(payload.Length, 64 - head.Length)));
                        }
                        length += payload.Length;
                        uncredited += payload.Length;
                        if (creditEvery > 0 && uncredited >= creditEvery)
                        {
                            TrySend([.. WindowUpdateFrame(0, (int)uncredited), .. WindowUpdateFrame(streamId, (int)uncredited)]);
                            uncredited = 0;
                            Thread.Sleep(2);   // a client reading at its own pace
                        }
                    }
                    received.Streams[streamId] = (length, ended || (flags & EndStream) != 0, head);
                }
            }
        }

        // Best effort: the server may have ended the connection already. False once a write is refused.
        public bool TrySend(byte[] bytes)
        {
            try
            {
                _stream.Write(bytes);
                _stream.Flush();
                return true;
            }
            catch (IOException)
            {
                return false;   // gone
            }
        }

        /// <summary>Milliseconds until the server ends the connection, or -1 if it has not within the time given.</summary>
        public long WaitForEnd(int timeoutMs)
        {
            var clock = Stopwatch.StartNew();
            try
            {
                while (Next(timeoutMs - (int)clock.ElapsedMilliseconds) is not null)
                {
                    // whatever follows the GOAWAY: only the end counts
                }
                return clock.ElapsedMilliseconds;
            }
            catch (TimeoutException)
            {
                return -1;
            }
        }

        private (byte Type, byte Flags, int StreamId, byte[] Payload)? Next(int timeoutMs)
        {
            long deadline = Environment.TickCount64 + Math.Max(timeoutMs, 0);
            while (true)
            {
                if (_in.Count >= 9)
                {
                    int length = (_in[0] << 16) | (_in[1] << 8) | _in[2];
                    if (_in.Count >= 9 + length)
                    {
                        byte[] head = _in.GetRange(0, 9).ToArray();
                        byte[] payload = _in.GetRange(9, length).ToArray();
                        _in.RemoveRange(0, 9 + length);
                        return (head[3], head[4], (int)(BinaryPrimitives.ReadUInt32BigEndian(head.AsSpan(5)) & 0x7FFFFFFF), payload);
                    }
                }

                if (_ended)
                {
                    return null;
                }

                _pending ??= _stream.ReadAsync(_buffer).AsTask();
                int left = (int)(deadline - Environment.TickCount64);
                bool done;
                try
                {
                    done = left > 0 && _pending.Wait(left);
                }
                catch (AggregateException)
                {
                    done = true;   // reset: the connection is gone either way
                }

                if (!done)
                {
                    throw new TimeoutException();
                }

                int read = _pending.IsCompletedSuccessfully ? _pending.Result : 0;
                _reset |= !_pending.IsCompletedSuccessfully;
                _pending = null;
                if (read == 0)
                {
                    _ended = true;
                    continue;
                }
                _in.AddRange(_buffer.AsSpan(0, read).ToArray());
            }
        }

        public void Dispose()
        {
            try
            {
                _stream.Dispose();
            }
            catch
            {
                // already gone
            }
            _socket.Dispose();
        }
    }
}
