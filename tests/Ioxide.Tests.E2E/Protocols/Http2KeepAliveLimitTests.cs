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
/// The keep-alive limit on ioxide.http2 (TcpOptions.MaxRequestsPerConnection, MaxConnectionAgeMs) over a real socket, on
/// ioxide's TCP and TLS pipes: each stream counts as a request, and the one that reaches the limit draws a GOAWAY naming it
/// at once. The streams up to it are answered, those the client opened after it are refused, and the connection closes,
/// so the client's next requests go out on a new one, as HttpClient's do. KeepAliveLimitTests (Unit) has
/// TcpConnection.CountRequest's own cases.
/// </summary>
internal static class Http2KeepAliveLimitTests
{
    private const byte DataType = 0x0, RstStreamType = 0x3, SettingsType = 0x4, GoAwayType = 0x7;
    private const byte EndStream = 0x1, EndHeaders = 0x4, Ack = 0x1;

    private static readonly byte[] Open = [.. "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8, .. Frame(SettingsType, 0, 0, [])];

    public static void Register(Runner runner)
    {
        foreach (bool tls in new[] { false, true })
        {
            bool overTls = tls;
            runner.Test($"h2 keep-alive limit over {(tls ? "TLS" : "TCP")}: with MaxRequestsPerConnection 2, stream 3 draws GOAWAY(3) at once, streams 1 and 3, in flight, are answered, stream 5 is refused, and the connection closes; a new one is served", () =>
            {
                Server server = Server.Start(new TcpOptions { MaxRequestsPerConnection = 2 }, overTls, answerAfterMs: 200);
                using (Wire client = Wire.Connect(server.Port, overTls))
                {
                    client.Send([.. Open, .. Get(1), .. Get(3), .. Get(5)]);
                    string seen = client.Read(10_000);
                    Assert.True(seen.StartsWith("GOAWAY 3 0x0, RST_STREAM 5 0x7, "), $"the GOAWAY and the refusal did not come first, ahead of the answers: [{seen}]");
                    Assert.True(seen.Contains("1: answered") && seen.Contains("3: answered"), $"a stream up to the GOAWAY's went unanswered: [{seen}]");
                    Assert.True(seen.EndsWith(", GOAWAY 3 0x0, end"), $"the connection did not close after its last answer, with a GOAWAY naming no stream past 3: [{seen}]");
                }

                using Wire next = Wire.Connect(server.Port, overTls);
                next.Send([.. Open, .. Get(1)]);
                Assert.Equal("1: answered", next.Read(10_000, until: "1: answered"));
                Assert.Equal(2, server.Served);
            });
        }

        runner.Test("h2 keep-alive limit: with MaxConnectionAgeMs 400, a stream on a younger connection is answered with no GOAWAY, and the first stream past that age draws GOAWAY(3), is answered, and the connection closes", () =>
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
            Assert.Equal("GOAWAY 3 0x0, 3: answered, GOAWAY 3 0x0, end", client.Read(10_000));
        });

        runner.Test("h2 keep-alive limit: control: with neither limit set, the default, eight streams on one connection are answered with no GOAWAY, and it serves on", () =>
        {
            Server server = Server.Start(new TcpOptions(), tls: false, answerAfterMs: 0);
            using Wire client = Wire.Connect(server.Port, tls: false);
            client.Send([.. Open, .. Get(1), .. Get(3), .. Get(5), .. Get(7)]);
            Assert.Equal("1: answered, 3: answered, 5: answered, 7: answered", client.Read(10_000, until: "7: answered"));
            client.Send([.. Get(9), .. Get(11), .. Get(13), .. Get(15)]);
            Assert.Equal("9: answered, 11: answered, 13: answered, 15: answered", client.Read(10_000, until: "15: answered"));
            Assert.Equal(1, server.Served);
        });

        runner.Test("h2 keep-alive limit: HttpClient's six requests one after another, with MaxRequestsPerConnection 2, are all answered, two on each of three connections", () =>
        {
            Server server = Server.Start(new TcpOptions { MaxRequestsPerConnection = 2 }, tls: false, answerAfterMs: 0);
            using HttpClient client = H2Client();
            for (int i = 1; i <= 6; i++)
            {
                Assert.Equal("answered", client.GetStringAsync($"http://127.0.0.1:{server.Port}/").GetAwaiter().GetResult());
            }
            Assert.Equal(3, server.Served);
        });

        runner.Test("h2 keep-alive limit: HttpClient's eight requests at once, with MaxRequestsPerConnection 4, are all answered: those past the limit go again on a new connection", () =>
        {
            Server server = Server.Start(new TcpOptions { MaxRequestsPerConnection = 4 }, tls: false, answerAfterMs: 100);
            using HttpClient client = H2Client();
            Task<string>[] requests = [.. Enumerable.Range(0, 8).Select(_ => client.GetStringAsync($"http://127.0.0.1:{server.Port}/"))];
            Assert.True(Task.WaitAll(requests, 10_000), "the requests were not all answered in time");
            Assert.True(requests.All(r => r.Result == "answered"), "a request was not answered");
            Assert.True(server.Served >= 2, $"eight requests were served on {server.Served} connection(s), past a limit of four");
        });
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
        Timeout = TimeSpan.FromSeconds(10),
    };

    /// <summary>
    /// One reactor serving ioxide.http2 over TCP or ioxide's TLS, its handler answering "answered", after a delay if given:
    /// the requests of a connection wait on one delay, so they are in flight together.
    /// </summary>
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
                var timer = new RingTimer(conn.Reactor);
                bool served = false;
                Task? answerAt = null;
                async Task Delay() => await timer.DelayAsync(answerAfterMs);
                Func<Http2Request, ValueTask<Http2Response>> handler = async _ =>
                {
                    if (!served)
                    {
                        served = true;
                        Interlocked.Increment(ref server._served);
                    }
                    if (answerAfterMs > 0)
                    {
                        await (answerAt ??= Delay());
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

        /// <summary>
        /// What the server says, in order, up to <paramref name="until"/>, or to the connection's end: "GOAWAY last 0xcode",
        /// "RST_STREAM id 0xcode", "id: body" once a stream's answer ends, and "end". Its SETTINGS are acknowledged.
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
