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
/// (Unit) has the cases around it over StrictClient, whose input is a default Pipe. There the connection's own close
/// shows wherever the last stream ends, as that pipe's cancel ends a read already waiting. ioxide's pipes cancel only
/// the next read until #712 (TCP) and #716 (TLS), so here the server's close once its last answer is out, the client
/// staying connected, is pending on them. A client that closes once it has its answers, as Go's does, is served now.
/// </summary>
internal static class Http2PeerGoAwayWireTests
{
    private const byte DataType = 0x0, HeadersType = 0x1, SettingsType = 0x4, GoAwayType = 0x7;
    private const byte EndStream = 0x1, EndHeaders = 0x4, Ack = 0x1;

    private static readonly byte[] Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray();

    // :method GET, :scheme http, :path /, and an :authority, as clients send one.
    private static readonly byte[] GetBlock = [0x82, 0x86, 0x84, 0x01, 9, .. "a.example"u8.ToArray()];

    public static void Register(Runner runner)
    {
        foreach (bool overTls in new[] { false, true })
        {
            bool tls = overTls;
            string over = tls ? "TLS" : "TCP";

            runner.Test($"h2 GOAWAY over {over}: a request in flight at the client's GOAWAY(NO_ERROR) is answered whole, the server's GOAWAY(1, NO_ERROR) follows, and the connection ends at the client's close", () =>
            {
                GoAwayServer server = GoAwayServer.Start(tls, answerAfterMs: 300);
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
            });

            runner.Test($"h2 GOAWAY over {over}: a GOAWAY(NO_ERROR) that finds nothing in flight gets the server's GOAWAY, and the server ends the connection at once", () =>
            {
                GoAwayServer server = GoAwayServer.Start(tls, answerAfterMs: 0);
                using WireClient client = WireClient.Connect(server.Port, tls);
                client.Send([.. Preface, .. Frame(SettingsType, 0, 0, []), .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock)]);
                Assert.Equal("answered", client.ReadUntilEnd(1, 5_000));

                client.Send(GoAwayFrame(0, 0));
                Seen seen = client.ReadUntilGoAway(5_000);
                Assert.Equal("GOAWAY 1 0x0", seen.GoAway);
                long endedAfter = client.WaitForEnd(3_000);
                Assert.True(endedAfter >= 0, "the server kept the connection open after its GOAWAY, with nothing in flight");
            });

            runner.Pending($"h2 GOAWAY over {over}: once its last answer is out the server ends the connection itself, the client staying connected", () =>
            {
                GoAwayServer server = GoAwayServer.Start(tls, answerAfterMs: 300);
                using WireClient client = WireClient.Connect(server.Port, tls);
                client.Send([.. Preface, .. Frame(SettingsType, 0, 0, []), .. Frame(HeadersType, EndHeaders | EndStream, 1, GetBlock), .. GoAwayFrame(0, 0)]);

                Seen seen = client.ReadUntilGoAway(5_000);
                Assert.Equal("answered", seen.Body);
                Assert.Equal("GOAWAY 1 0x0", seen.GoAway);

                // The answer is sent outside a read pass, so the read loop is parked on a read when the connection
                // closes, and only a cancel that reaches a read already waiting ends it before the client does.
                long endedAfter = client.WaitForEnd(3_000);
                Assert.True(endedAfter >= 0, "the server kept the connection open after its GOAWAY, its last stream answered");
            }, because: tls
                ? "#716: TlsDecryptingPipeReader.CancelPendingRead only cancels the next read, so the read the loop waits on once its last answer is out ends at the client's close or ReadTimeoutMs"
                : "#673, fixed by #712: TcpConnectionPipeReader.CancelPendingRead only cancels the next read, so the read the loop waits on once its last answer is out ends at the client's close or ReadTimeoutMs",
               failsWith: "kept the connection open");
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

    /// <summary>What a client saw up to the server's GOAWAY: stream 1's frames by their flags, its body, the GOAWAY.</summary>
    private sealed record Seen(string Stream1, string Body, string GoAway, long GoAwayAtMs);

    /// <summary>
    /// One reactor serving ioxide.http2 over TCP or ioxide's TLS, its handler answering after a delay. The harness
    /// stops it once the test is over.
    /// </summary>
    private sealed class GoAwayServer
    {
        public int Port { get; private set; }

        /// <summary>When the connection that served a request ended, on <see cref="Clock"/>.</summary>
        public TaskCompletionSource<long> Ended { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Stopwatch Clock { get; } = Stopwatch.StartNew();

        public static GoAwayServer Start(bool tls, int answerAfterMs)
        {
            var server = new GoAwayServer();
            TlsService? service = null;
            var config = new ServerConfig
            {
                RecvBufferSize = 4096,
                RecvSlots = 256,
                Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = 10_000 },
            };

            (int port, _, _) = TestServer.StartConfigured(async (reactor, conn) =>
            {
                var timer = new RingTimer(reactor);
                bool served = false;   // the harness's readiness probe connects too, and asks nothing
                Func<Http2Request, ValueTask<Http2Response>> handler = async _ =>
                {
                    served = true;
                    if (answerAfterMs > 0)
                    {
                        await timer.DelayAsync(answerAfterMs);   // a handler waiting on a database
                    }
                    return Http2Response.Text("answered");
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
                    conn.DecRef();
                }
            }, config, tls ? reactor =>
            {
                (string certificate, string key) = TestCert.Ensure();
                service = TlsService.Start(reactor, new TlsOptions { CertificatePath = certificate, KeyPath = key, Alpn = ["h2"] });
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

        // Since the last Send.
        private readonly Stopwatch _clock = new();

        private WireClient(Socket socket, Stream stream)
        {
            _socket = socket;
            _stream = stream;
        }

        public static WireClient Connect(int port, bool tls)
        {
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
