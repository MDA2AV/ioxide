using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using ioxide;
using ioxide.http2;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// The keep-alive limit on ioxide.http2 (TcpOptions.MaxRequestsPerConnection, MaxConnectionAgeMs) over a real socket, on
/// ioxide's TCP and TLS pipes. Each stream counts as a request, and at the one that reaches the limit the connection shuts
/// down as RFC 9113 6.8 asks: a GOAWAY naming no stream yet, then a PING. The streams the client opens until it answers the
/// PING are served, the ACK draws a GOAWAY naming the last of them, one opened after that is refused, and the connection
/// closes once those up to it are answered, so HttpClient, with far more requests in flight than the limit, loses none.
/// KeepAliveLimitTests (Unit) has TcpConnection.CountRequest's own cases.
/// </summary>
internal static class Http2KeepAliveLimitTests
{
    private const byte DataType = 0x0, RstStreamType = 0x3, SettingsType = 0x4, PingType = 0x6, GoAwayType = 0x7;
    private const byte EndStream = 0x1, EndHeaders = 0x4, Ack = 0x1;

    private static readonly byte[] Open = [.. "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8, .. Frame(SettingsType, 0, 0, [])];

    public static void Register(Runner runner)
    {
        foreach (bool tls in new[] { false, true })
        {
            bool overTls = tls;
            runner.Test($"h2 keep-alive limit over {(tls ? "TLS" : "TCP")}: with MaxRequestsPerConnection 2, stream 3 draws GOAWAY(2^31-1) and a PING; streams 5 and 7, opened before the client answers it, are served; the ACK draws GOAWAY(7), stream 9 after it is refused, and the connection closes once 1 to 7 are answered; a new one is served", () =>
            {
                Server server = Server.Start(new TcpOptions { MaxRequestsPerConnection = 2 }, overTls, answerAfterMs: 300);
                using (Wire client = Wire.Connect(server.Port, overTls))
                {
                    client.Send([.. Open, .. Get(1), .. Get(3)]);
                    Assert.Equal("GOAWAY 2147483647 0x0, PING", client.Read(10_000, until: "PING"));
                    client.Send([.. Get(5), .. Get(7)]);   // sent before the client had read the GOAWAY
                    client.AckPing();
                    Assert.Equal("GOAWAY 7 0x0", client.Read(10_000, until: "GOAWAY 7 0x0"));
                    client.Send(Get(9));
                    string rest = client.Read(10_000);
                    Assert.True(rest.StartsWith("RST_STREAM 9 0x7, "), $"stream 9, opened after GOAWAY(7), was not refused at once: [{rest}]");
                    Assert.True(new[] { 1, 3, 5, 7 }.All(id => rest.Contains($"{id}: answered")), $"a stream up to 7 went unanswered: [{rest}]");
                    Assert.True(rest.EndsWith(", GOAWAY 7 0x0, end"), $"the connection did not close after its last answer, its GOAWAY naming no stream past 7: [{rest}]");
                }

                using Wire next = Wire.Connect(server.Port, overTls);
                next.Send([.. Open, .. Get(1)]);
                Assert.Equal("1: answered", next.Read(10_000, until: "1: answered"));
                Assert.Equal(2, server.Served);
            });
        }

        runner.Test("h2 keep-alive limit: with MaxConnectionAgeMs 400, a stream on a younger connection is answered with no GOAWAY, and the first past that age draws GOAWAY(2^31-1) and a PING and is answered; the ACK draws GOAWAY(3), and the connection closes", () =>
        {
            const int AgeMs = 400;
            Server server = Server.Start(new TcpOptions { MaxConnectionAgeMs = AgeMs }, tls: false, answerAfterMs: 0);
            var sinceConnect = Stopwatch.StartNew();
            using Wire client = Wire.Connect(server.Port, tls: false);
            client.Send([.. Open, .. Get(1)]);
            string first = client.Read(10_000, until: "1: answered");
            if (sinceConnect.ElapsedMilliseconds >= AgeMs / 2)
            {
                throw new SkipException($"stream 1 took {sinceConnect.ElapsedMilliseconds} ms to be answered: too slow here to show a connection younger than {AgeMs} ms");
            }
            Assert.Equal("1: answered", first);

            // Counted from the answer, which came after the accept, so the connection is past the age however late that was.
            Thread.Sleep(AgeMs + 100);
            client.Send(Get(3));
            Assert.Equal("GOAWAY 2147483647 0x0, PING, 3: answered", client.Read(10_000, until: "3: answered"));
            client.AckPing();
            Assert.Equal("GOAWAY 3 0x0, GOAWAY 3 0x0, end", client.Read(10_000));
        });

        // RFC 9113 6.8's two steps are what keeps these: with GOAWAY naming the last stream at once, every request already
        // on its way past it was refused, and HttpClient gave up on those its retries ran out for.
        foreach ((int limit, int workers, int each, int answerAfterMs) in new[] { (3, 40, 5, 50), (50, 100, 20, 0) })
        {
            (int max, int atOnce, int count, int delay) = (limit, workers, each, answerAfterMs);
            runner.Test($"h2 keep-alive limit: HttpClient with {atOnce} requests at a time, {atOnce * count} in all, against MaxRequestsPerConnection {max}, loses none", () =>
            {
                Server server = Server.Start(new TcpOptions { MaxRequestsPerConnection = max }, tls: false, delay);
                using HttpClient client = H2Client();
                int failed = 0;
                string? firstFailure = null;
                Task[] running = [.. Enumerable.Range(0, atOnce).Select(async _ =>
                {
                    for (int i = 0; i < count; i++)
                    {
                        try
                        {
                            Assert.Equal("answered", await client.GetStringAsync($"http://127.0.0.1:{server.Port}/"));
                        }
                        catch (Exception e)
                        {
                            Interlocked.Increment(ref failed);
                            Interlocked.CompareExchange(ref firstFailure, e.GetBaseException().Message, null);
                        }
                    }
                })];
                Assert.True(Task.WaitAll(running, 60_000), "the requests were not all answered in time");
                Assert.True(failed == 0, $"{failed} of {atOnce * count} requests failed, the first with: {firstFailure}");
                Assert.True(server.Served > 1, $"{atOnce * count} requests were served on one connection, past a limit of {max}");
            });
        }
    }

    // :method GET, :scheme http, :path /, from the static table.
    private static byte[] Get(int streamId) => Frame(0x1, EndHeaders | EndStream, streamId, [0x82, 0x86, 0x84]);

    private static byte[] Frame(byte type, int flags, int streamId, ReadOnlySpan<byte> payload)
    {
        byte[] frame = new byte[9 + payload.Length];
        frame[0] = (byte)(payload.Length >> 16);
        frame[1] = (byte)(payload.Length >> 8);
        frame[2] = (byte)payload.Length;
        frame[3] = type;
        frame[4] = (byte)flags;
        BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(5), streamId);
        payload.CopyTo(frame.AsSpan(9));
        return frame;
    }

    // Cleartext HTTP/2 with prior knowledge.
    private static HttpClient H2Client() => new(new SocketsHttpHandler())
    {
        DefaultRequestVersion = HttpVersion.Version20,
        DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        Timeout = TimeSpan.FromSeconds(20),
    };

    /// <summary>One reactor serving ioxide.http2 over TCP or ioxide's TLS, its handler answering "answered", a delay late.</summary>
    private sealed class Server
    {
        private int _served;

        public int Port { get; private set; }

        /// <summary>Connections that served a request: the harness's readiness probe asks for none.</summary>
        public int Served => Volatile.Read(ref _served);

        public static Server Start(TcpOptions tcp, bool tls, int answerAfterMs)
        {
            var server = new Server();
            TlsService? service = null;
            var config = new ServerConfig
            {
                RecvBufferSize = 4096,
                RecvSlots = 256,
                Tcp = tcp with { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64 },
            };

            (server.Port, _, _) = TestServer.StartConfigured(async conn =>
            {
                bool served = false;
                Func<Http2Request, ValueTask<Http2Response>> handler = async _ =>
                {
                    if (!served)
                    {
                        served = true;
                        Interlocked.Increment(ref server._served);
                    }
                    if (answerAfterMs > 0)
                    {
                        await Task.Delay(answerAfterMs);   // in flight meanwhile, as a handler waiting on a database is
                    }
                    return Http2Response.Text("answered");
                };

                if (!tls)
                {
                    await new Http2Connection(conn).RunAsync(handler);
                    return;
                }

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
            }, config, tls ? reactor =>
            {
                (string certificate, string key) = TestCert.Ensure();
                service = TlsService.Start(reactor, new TlsOptions { CertificatePath = certificate, KeyPath = key, Alpn = ["h2"] });
            } : null);

            return server;
        }
    }

    /// <summary>A raw HTTP/2 client over a socket, or over an SslStream on it, that reads what the server says.</summary>
    private sealed class Wire : IDisposable
    {
        private readonly Socket _socket;
        private readonly Stream _stream;
        private readonly byte[] _buffer = new byte[16 * 1024];
        private readonly List<byte> _in = [];
        private readonly Dictionary<int, List<byte>> _bodies = [];
        private byte[] _ping = [];

        private Wire(Socket socket, Stream stream)
        {
            _socket = socket;
            _stream = stream;
        }

        public static Wire Connect(int port, bool tls)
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
                stream = ssl;
            }
            return new Wire(socket, stream);
        }

        public void Send(byte[] bytes)
        {
            _stream.Write(bytes);
            _stream.Flush();
        }

        /// <summary>Answers the server's last PING, which this client otherwise leaves unanswered.</summary>
        public void AckPing() => Send(Frame(PingType, Ack, 0, _ping));

        /// <summary>
        /// What the server says, in order, up to <paramref name="until"/>, or to the connection's end: "GOAWAY last 0xcode",
        /// "RST_STREAM id 0xcode", "PING", "id: body" once a stream's answer ends, and "end". Its SETTINGS are acknowledged.
        /// </summary>
        public string Read(int timeoutMs, string until = "end")
        {
            var seen = new List<string>();
            long deadline = Environment.TickCount64 + timeoutMs;
            while (seen.Count == 0 || seen[^1] != until)
            {
                if (_in.Count >= 9 && _in.Count >= 9 + ((_in[0] << 16) | (_in[1] << 8) | _in[2]))
                {
                    if (Next() is { } line)
                    {
                        seen.Add(line);
                    }
                    continue;
                }

                Task<int> read = _stream.ReadAsync(_buffer).AsTask();
                Assert.True(read.Wait((int)Math.Max(0, deadline - Environment.TickCount64)), $"no '{until}' in time: [{string.Join(", ", seen)}]");
                if (read.Result == 0)
                {
                    seen.Add("end");
                    Assert.True(until == "end", $"the connection ended before '{until}': [{string.Join(", ", seen)}]");
                }
                _in.AddRange(_buffer.AsSpan(0, read.Result));
            }
            return string.Join(", ", seen);
        }

        // The frame at the head of what was read, taken off it.
        private string? Next()
        {
            int length = (_in[0] << 16) | (_in[1] << 8) | _in[2];
            byte type = _in[3], flags = _in[4];
            int streamId = (_in[5] << 24 | _in[6] << 16 | _in[7] << 8 | _in[8]) & 0x7FFFFFFF;
            byte[] payload = _in.GetRange(9, length).ToArray();
            _in.RemoveRange(0, 9 + length);

            switch (type)
            {
                case SettingsType when (flags & Ack) == 0:
                    Send(Frame(SettingsType, Ack, 0, []));
                    return null;
                case PingType when (flags & Ack) == 0:
                    _ping = payload;
                    return "PING";
                case GoAwayType:
                    return $"GOAWAY {BinaryPrimitives.ReadInt32BigEndian(payload) & 0x7FFFFFFF} 0x{BinaryPrimitives.ReadUInt32BigEndian(payload.AsSpan(4)):x}";
                case RstStreamType:
                    return $"RST_STREAM {streamId} 0x{BinaryPrimitives.ReadUInt32BigEndian(payload):x}";
                case DataType:
                    List<byte> body = _bodies.TryGetValue(streamId, out List<byte>? started) ? started : _bodies[streamId] = [];
                    body.AddRange(payload);
                    return (flags & EndStream) != 0 ? $"{streamId}: {Encoding.ASCII.GetString(body.ToArray())}" : null;
                default:
                    return null;
            }
        }

        public void Dispose()
        {
            _stream.Dispose();
            _socket.Dispose();
        }
    }
}
