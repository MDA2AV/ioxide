using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using ioxide;
using ioxide.http3;
using ioxide.nghttp3;
using ioxide.ngtcp2;

namespace Ioxide.Tests;

/// <summary>
/// The Retry (RFC 9000 8.1.2) a new client gets once a reactor has <see cref="QuicEngine.OpenHandshakesBeforeRetry"/>
/// handshakes open: who is asked, what the token is good for, and what a handshake that comes to nothing leaves behind.
/// </summary>
internal static class QuicRetryTests
{
    private const ulong InvalidToken = 0x0b;   // RFC 9000 20.1

    public static void Register(Runner runner)
    {
        runner.Test("quic: a client asked for its address has no connection until it is back with the token", () =>
        {
            var server = new Server(before: 0);

            using var raw = new RawInitial(server.Port);
            byte[] hello = Hello(raw);
            RawInitial.Reply asked = raw.Exchange(hello);
            Assert.True(asked.SawRetry && !asked.SawServerHello,
                $"with no handshake allowed before a Retry, the server {QuicSniHostileTests.Describe(asked)}");
            Assert.True(server.Started == 0, "a connection was built for a client that had not proven its address");

            raw.Follow(asked);
            RawInitial.Reply answered = raw.Exchange(hello);
            Assert.True(answered.SawServerHello, $"back with the token, the server {QuicSniHostileTests.Describe(answered)}");
            Assert.Equal(1, server.Started);
        });

        runner.Test("quic: ngtcp2's own client follows the Retry and is served", () =>
        {
            // It checks the Retry's integrity tag, and both connection IDs the transport parameters must then name.
            var server = new Server(before: 0);
            AssertServed(server.Port);
            Assert.Equal(1, server.Started);
        });

        runner.Test("quic: ioxide's own client follows the Retry", () =>
        {
            var server = new Server(before: 0);
            var client = new QuicClientEngine("h3");   // never disposed: its connection outlives the test
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            TestServer.StartQuicClientHost(static _ => Task.CompletedTask, reactor =>
                client.Connect(reactor, "127.0.0.1", (ushort)server.Port, "localhost").HandshakeCompleted = () => done.TrySetResult());

            Assert.True(done.Task.Wait(10_000), "the handshake did not finish");
        });

        runner.Test("quic: the client past OpenHandshakesBeforeRetry open handshakes is asked, and none is once those have timed out", () =>
        {
            const int Before = 3;
            var server = new Server(Before, handshakeTimeoutMs: 2_000);

            var silent = new RawInitial[Before];
            for (int i = 0; i < Before; i++)
            {
                silent[i] = new RawInitial(server.Port);
                AssertAnswered(silent[i], $"client {i + 1} of {Before}");
            }

            AssertAsked(server.Port, "the next client");
            AssertServed(server.Port);

            long deadline = Environment.TickCount64 + 10_000;
            while (true)
            {
                using var late = new RawInitial(server.Port);
                RawInitial.Reply reply = late.Exchange(Hello(late));
                if (reply.SawServerHello)
                {
                    break;
                }
                Assert.True(Environment.TickCount64 < deadline,
                    $"long after the silent clients timed out, the server {QuicSniHostileTests.Describe(reply)}");
                Thread.Sleep(100);
            }

            foreach (RawInitial raw in silent)
            {
                raw.Dispose();
            }
        });

        runner.Test("quic: a handshake that finished, failed or could not be read no longer counts as open", () =>
        {
            var server = new Server(before: 1);

            using var connected = new H3TestClient("127.0.0.1", server.Port);
            connected.Connect();
            Assert.True(connected.CompleteHandshake(10_000), "the handshake did not finish");

            using (var closed = new H3TestClient("127.0.0.1", server.Port))
            {
                closed.Connect();
                Assert.True(closed.CompleteHandshake(10_000), "the second handshake did not finish");
                closed.Close();
            }

            using var otherProtocol = new RawInitial(server.Port);
            RawInitial.Reply refused = otherProtocol.Exchange(QuicSniHostileTests.Hello(otherProtocol, [("localhost", 0)], alpn: "h2"));
            Assert.True(refused.Closed, $"a client that offers only h2: the server {QuicSniHostileTests.Describe(refused)}");

            using var unreadable = new RawInitial(server.Port);
            unreadable.SendPacket(Unreadable(unreadable));
            Assert.True(SpinWait.SpinUntil(() => server.Ended == 3, 10_000), $"{server.Ended} of 3 connections ended");

            using var open = new RawInitial(server.Port);
            AssertAnswered(open, "with none open");
            AssertAsked(server.Port, "with one open");   // the control: that one does count
            Assert.Equal(200, connected.Get("/", 10_000).Status);
        });

        runner.Test("quic: a token proves the address the Retry went to, and no other", () =>
        {
            var server = new Server(before: 0);

            using var asked = new RawInitial(server.Port);
            RawInitial.Reply retry = asked.Exchange(Hello(asked));
            Assert.True(retry.SawRetry, $"the server {QuicSniHostileTests.Describe(retry)}");

            using var other = new RawInitial(server.Port);
            other.Follow(retry);
            RawInitial.Reply refused = other.Exchange(Hello(other));
            Assert.True(refused.Closed && refused.CloseError == InvalidToken,
                $"another address with the same token must be closed with INVALID_TOKEN; the server {QuicSniHostileTests.Describe(refused)}");
            Assert.True(server.Started == 0, "a connection was built for it");

            asked.Follow(retry);
            AssertAnswered(asked, "the address it was sent to");
        });

        runner.Test("quic: a token of another server's counts as none", () =>
        {
            foreach ((int before, int tokenLength) in new[] { (int.MaxValue, 1), (int.MaxValue, 90), (0, 1), (0, 90) })
            {
                var server = new Server(before);
                using var raw = new RawInitial(server.Port, tokenLength: tokenLength);
                RawInitial.Reply reply = raw.Exchange(Hello(raw));
                Assert.True(before == 0 ? reply.SawRetry : reply.SawServerHello,
                    $"a token of {tokenLength} bytes, OpenHandshakesBeforeRetry {before}: the server {QuicSniHostileTests.Describe(reply)}");
            }
        });

        runner.Test("quic: asking a client for its address allocates nothing on the reactor", () =>
        {
            const int Clients = 200;
            QuicConnectionFactory create = NewEngine(before: 0).CreateFactory();
            int asked = 0;
            long allocated = 0;
            int port = TestServer.StartDatagram(
                onDatagram: null,
                quicFactory: (Reactor reactor, in UdpDatagram datagram, in QuicCid dcid) =>
                {
                    long before = GC.GetAllocatedBytesForCurrentThread();
                    QuicConnection? conn = create(reactor, in datagram, in dcid);
                    Interlocked.Add(ref allocated, GC.GetAllocatedBytesForCurrentThread() - before);
                    Interlocked.Increment(ref asked);
                    return conn;
                },
                quicHandle: static _ => Task.CompletedTask).UdpPort;

            for (int i = 0; i < Clients; i++)
            {
                AssertAsked(port, $"client {i + 1}");
            }

            long each = Interlocked.Read(ref allocated) / Volatile.Read(ref asked);
            Assert.True(each < 64, $"{each} bytes each");
        });

        runner.Test("quic: a ClientHello whose second packet comes first is answered with a Retry, and then taken in that order", () =>
        {
            var server = new Server(before: int.MaxValue);

            using var raw = new RawInitial(server.Port);
            byte[] hello = Hello(raw);
            int half = hello.Length / 2;

            raw.SendPacket(raw.PacketFor(hello.AsSpan(half), half));
            RawInitial.Reply asked = raw.Receive();
            Assert.True(asked.SawRetry, $"the second half alone: the server {QuicSniHostileTests.Describe(asked)}");

            // The first half is on its way by then. A connection for it would stay until the handshake timed out.
            raw.SendPacket(raw.PacketFor(hello.AsSpan(0, half)));
            RawInitial.Reply askedToo = raw.Receive();
            Assert.True(askedToo.SawRetry, $"the first half behind it: the server {QuicSniHostileTests.Describe(askedToo)}");
            Assert.True(SpinWait.SpinUntil(() => server.Ended == 1, 5_000) && server.Started == 1,
                $"{server.Started} connections were built and {server.Ended} ended");

            raw.Follow(asked);
            raw.SendPacket(raw.PacketFor(hello.AsSpan(half), half));
            raw.SendPacket(raw.PacketFor(hello.AsSpan(0, half)));
            RawInitial.Reply answered = raw.Receive();
            Assert.True(answered.SawServerHello, $"both halves with the token: the server {QuicSniHostileTests.Describe(answered)}");
            Assert.Equal(2, server.Started);

            AssertAnswered(new RawInitial(server.Port), "the next client");
        });

        foreach (QuicRouting routing in new[] { QuicRouting.Forward, QuicRouting.KernelFilter })
        {
            runner.Test($"quic: every client of a fleet follows its Retry to a connection (routing {routing})", () =>
            {
                const int Clients = 24;
                var served = new StrongBox<int>();
                (int port, _) = TestServer.StartQuicSharded(4, NewEngine(before: 0).CreateFactory(), conn =>
                {
                    Interlocked.Increment(ref served.Value);
                    return new Nghttp3Connection(conn).RunAsync(static _ => Nghttp3Response.Text("ok"));
                }, routing: routing);

                for (int i = 0; i < Clients; i++)
                {
                    AssertServed(port);
                }
                Assert.Equal(Clients, Volatile.Read(ref served.Value));
            });
        }

        runner.Test("quic: under KernelFilter a client is back at the reactor that asked it", () =>
        {
            const int Clients = 16;
            int asker = -1, server = -1, moved = 0;
            QuicConnectionFactory create = NewEngine(before: 0).CreateFactory();
            (int port, _) = TestServer.StartQuicSharded(4, (Reactor reactor, in UdpDatagram datagram, in QuicCid dcid) =>
            {
                QuicConnection? conn = create(reactor, in datagram, in dcid);
                Volatile.Write(ref (conn is null ? ref asker : ref server), reactor.ShardIndex);
                return conn;
            }, static conn => new Nghttp3Connection(conn).RunAsync(static _ => Nghttp3Response.Text("ok")), routing: QuicRouting.KernelFilter);

            // One at a time, so both are the same client's.
            for (int i = 0; i < Clients; i++)
            {
                AssertServed(port);
                moved += Volatile.Read(ref asker) == Volatile.Read(ref server) ? 0 : 1;
            }
            Assert.True(moved == 0, $"{moved} of {Clients} clients were served by another reactor than the one that asked");
        });

        runner.Test("quic: each reactor counts its own open handshakes", () =>
        {
            const int Reactors = 2;
            int[] started = new int[Reactors], asked = new int[Reactors];
            QuicConnectionFactory create = NewEngine(before: 1).CreateFactory();
            (int port, _) = TestServer.StartQuicSharded(Reactors, (Reactor reactor, in UdpDatagram datagram, in QuicCid dcid) =>
            {
                QuicConnection? conn = create(reactor, in datagram, in dcid);
                Interlocked.Increment(ref (conn is null ? asked : started)[reactor.ShardIndex]);
                return conn;
            }, static _ => Task.CompletedTask);

            // Clients that stop after their hello, until each reactor has seen two: it takes the first and asks the second.
            var clients = new List<RawInitial>();
            while (clients.Count < 40 && !Enumerable.Range(0, Reactors).All(r => Volatile.Read(ref started[r]) + Volatile.Read(ref asked[r]) >= 2))
            {
                var raw = new RawInitial(port);
                clients.Add(raw);
                raw.Exchange(Hello(raw));
            }
            clients.ForEach(static raw => raw.Dispose());
            Assert.True(started.All(static n => n == 1) && asked.All(static n => n >= 1),
                $"started {string.Join(" and ", started)}, asked {string.Join(" and ", asked)}: each reactor takes one and asks the rest");
        });

        runner.Test("quic: a Retry leaves from the serving socket, also when the Initial came in on another", () =>
        {
            // A migrated peer's pin is that other socket, and closes with its connection: here it is closed already.
            QuicConnectionFactory create = NewEngine(before: 0).CreateFactory();
            var arrivalClosed = new StrongBox<bool>();
            int port = TestServer.StartDatagram(
                onDatagram: null,
                quicFactory: (Reactor reactor, in UdpDatagram datagram, in QuicCid dcid) =>
                {
                    UdpDatagram arrived = Volatile.Read(ref arrivalClosed.Value)
                        ? NewDatagram(int.MaxValue, datagram.LocalPort, datagram.PeerAddr, datagram.PeerAddrLen, datagram.Payload, 0, datagram.Tos)
                        : datagram;
                    return create(reactor, in arrived, in dcid);
                },
                quicHandle: static conn => new Nghttp3Connection(conn).RunAsync(static _ => Nghttp3Response.Text("ok"))).UdpPort;

            AssertServed(port);
            Volatile.Write(ref arrivalClosed.Value, true);
            AssertAsked(port, "a client whose arrival socket is closed");
        });

        foreach ((string stack, Func<QuicConnection, Task> handle) in new (string, Func<QuicConnection, Task>)[]
                 {
                     ("ioxide.nghttp3", static conn => new Nghttp3Connection(conn).RunAsync(static _ => Nghttp3Response.Text("ok"))),
                     ("ioxide.http3", static conn => new Http3Connection(conn).RunAsync(static _ => Http3Response.Text("ok"))),
                 })
        {
            runner.Test($"quic: a handshake that comes to nothing writes no line ({stack})", () =>
            {
                const int Each = 5;
                var server = new Server(before: int.MaxValue, handshakeTimeoutMs: 1_000, handle);
                using var log = new StderrCapture();

                for (int i = 0; i < Each; i++)
                {
                    using var raw = new RawInitial(server.Port);
                    raw.SendPacket(Unreadable(raw));

                    using var half = new RawInitial(server.Port);
                    half.SendPacket(half.PacketFor(Hello(half).AsSpan(100), 100));

                    using var silent = new RawInitial(server.Port);
                    silent.Exchange(Hello(silent));
                }

                Assert.True(SpinWait.SpinUntil(() => server.Ended == 3 * Each, 10_000),
                    $"{server.Started} connections were built and {server.Ended} ended, of {3 * Each}");
                AssertServed(server.Port);
                Assert.True(Lines(log).Length == 0, $"{Lines(log).Length} lines, such as: {Lines(log).FirstOrDefault()}");
            });
        }

        runner.Test("quic: a client the server refuses has a line, with the TLS alert that says why", () =>
        {
            (string ca, string cert, string key, _, _, _, _) = TestCert.EnsureMutualTls();
            QuicEngine asksCertificate = TestServer.Own(new QuicEngine(cert, key, cidLength: 8, alpn: ["h3"],
                clientCaPemPath: ca, requireClientCertificate: true));
            using var log = new StderrCapture();

            using var otherProtocol = new RawInitial(new Server(before: int.MaxValue).Port);
            otherProtocol.Exchange(QuicSniHostileTests.Hello(otherProtocol, [("localhost", 0)], alpn: "h2"));
            Assert.True(SpinWait.SpinUntil(() => Lines(log).Length == 1, 5_000), $"{Lines(log).Length} lines for a client without h3");

            using var nameless = new H3TestClient("127.0.0.1", TestServer.StartDatagram(
                onDatagram: null, quicFactory: asksCertificate.CreateFactory(), quicHandle: static _ => Task.CompletedTask).UdpPort);
            nameless.Connect();
            nameless.CompleteHandshake(3_000);
            Assert.True(SpinWait.SpinUntil(() => Lines(log).Length == 2, 5_000), $"{Lines(log).Length} lines with a client without a certificate");

            // RFC 8446 6.2: no_application_protocol, certificate_required.
            Assert.True(Lines(log)[0].EndsWith("ERR_CRYPTO (TLS alert 120)") && Lines(log)[1].EndsWith("ERR_CRYPTO (TLS alert 116)"),
                string.Join(" | ", Lines(log)));
        });

        runner.Test("control: an engine error past the handshake writes its line, and so does a client's in its handshake", () =>
        {
            const int Proto = -203;   // NGTCP2_ERR_PROTO
            using var log = new StderrCapture();

            var server = new Server(before: int.MaxValue, handle: static async conn =>
            {
                await conn.ReadAsync();   // a client's first bytes come after its handshake
                CloseFromEngine((QuicEngineConnection)conn, Proto);
            });
            using var client = new H3TestClient("127.0.0.1", server.Port);
            client.Connect();
            Assert.True(client.CompleteHandshake(10_000), "the handshake did not finish");
            client.Get("/", 2_000);
            Assert.True(SpinWait.SpinUntil(() => Lines(log).Length == 1, 5_000), $"the server wrote {Lines(log).Length} lines");

            var engine = new QuicClientEngine("h3");
            TestServer.StartQuicClientHost(static _ => Task.CompletedTask, reactor =>
                CloseFromEngine(engine.Connect(reactor, "127.0.0.1", 9, "localhost"), Proto));
            Assert.True(SpinWait.SpinUntil(() => Lines(log).Length == 2, 5_000), $"with the client's, {Lines(log).Length} lines");
        });

        runner.Test("quic: an engine asks past 128 open handshakes unless told otherwise", () =>
        {
            (string cert, string key) = TestCert.Ensure();
            using var engine = new QuicEngine(cert, key);
            Assert.Equal(128, engine.OpenHandshakesBeforeRetry);
        });

        RegisterChecks(runner);
    }

    // The check of a first packet on its own, where the clock, the address and the shard are the test's to choose.
    private static void RegisterChecks(Runner runner)
    {
        runner.Test("quic: OpenHandshakesBeforeRetry takes no negative number", () =>
        {
            bool refused = false;
            try
            {
                NewEngine(before: -1);
            }
            catch (ArgumentOutOfRangeException)
            {
                refused = true;
            }
            Assert.True(refused, "-1 was taken");
        });

        runner.Test("quic: a Retry's token is good for 10 seconds", () =>
        {
            QuicEngine engine = NewEngine(before: 0);
            byte[] address = Ipv4(port: 40_000);

            using var raw = new RawInitial(9);
            byte[] hello = Hello(raw);
            var retry = new RawInitial.Reply();
            Assert.True(RawInitial.TryReadRetry(Check(engine, address, raw.PacketFor(hello), requireToken: true, seconds: 100), retry), "no Retry");
            raw.Follow(retry);
            byte[] back = raw.PacketFor(hello);

            Assert.True(Check(engine, address, back, requireToken: true, seconds: 109.9).Length == 0, "refused after 9.9 s");
            byte[] late = Check(engine, address, back, requireToken: false, seconds: 110.1);
            Assert.True(late.Length > 0 && !RawInitial.TryReadRetry(late, new RawInitial.Reply()), "after 10.1 s it is not closed");
        });

        runner.Test("quic: another engine's Retry token proves nothing, and its client is told so by a server that asks", () =>
        {
            byte[] address = Ipv4(port: 40_000);
            using var raw = new RawInitial(9);
            byte[] hello = Hello(raw);
            var retry = new RawInitial.Reply();
            Assert.True(RawInitial.TryReadRetry(Check(NewEngine(before: 0), address, raw.PacketFor(hello), requireToken: true), retry), "no Retry");

            // A client takes one Retry (RFC 9000 17.2.5.2): asked again, it would only time out.
            raw.Follow(retry);
            byte[] answer = Check(NewEngine(before: 0), address, raw.PacketFor(hello), requireToken: true);
            Assert.True(answer.Length > 0, "the other engine took it");
            Assert.True(!RawInitial.TryReadRetry(answer, new RawInitial.Reply()), "the other engine asked again");
            var told = new RawInitial.Reply();
            raw.ReadInitials(answer, told);
            Assert.True(told.Closed && told.CloseError == InvalidToken, $"the other engine {QuicSniHostileTests.Describe(told)}");

            Assert.True(Check(NewEngine(before: 0), address, raw.PacketFor(hello), requireToken: false).Length == 0, "refused by one that asks nobody");
        });

        runner.Test("quic: a Retry names a connection ID of the reactor that sent it, to an IPv6 client too", () =>
        {
            QuicEngine engine = NewEngine(before: 0);
            foreach (byte[] address in new[] { Ipv4(port: 40_000), Ipv6(port: 40_000) })
            {
                for (uint shard = 0; shard < 5; shard++)
                {
                    for (int i = 0; i < 20; i++)
                    {
                        using var raw = new RawInitial(9);
                        var retry = new RawInitial.Reply();
                        byte[] packet = Check(engine, address, raw.PacketFor(Hello(raw)), requireToken: true, shard: shard, shardCount: 5);
                        Assert.True(RawInitial.TryReadRetry(packet, retry), "no Retry");
                        Assert.True(retry.RetryId.Length == 8 && retry.RetryId[0] % 5 == shard,
                            $"shard {shard} of 5 gave a connection ID of {retry.RetryId.Length} bytes that starts with {retry.RetryId[0]}");
                    }
                }
            }
        });

        runner.Test("quic: a Retry has room for a connection ID of 20 bytes", () =>
        {
            using var raw = new RawInitial(9);
            var retry = new RawInitial.Reply();
            byte[] packet = Check(NewEngine(before: 0, cidLength: 20), Ipv6(port: 40_000), raw.PacketFor(Hello(raw)), requireToken: true);
            Assert.True(RawInitial.TryReadRetry(packet, retry) && retry.RetryId.Length == 20, $"a connection ID of {retry.RetryId.Length} bytes");
        });

        runner.Test("quic: a first packet with a connection ID under 8 bytes starts no connection, whatever token it brings", () =>
        {
            QuicEngine engine = NewEngine(before: 0);
            for (int length = 0; length <= 8; length++)
            {
                using var raw = new RawInitial(9, dcidLength: length, tokenLength: 1);
                int result = CheckResult(engine, Ipv4(port: 40_000), raw.PacketFor(Hello(raw)), requireToken: false);
                Assert.True(length < 8 ? result < 0 : result == 0, $"{length} bytes: {result}");
            }
        });

        runner.Test("quic: a first packet from port 0, which nothing can answer, starts no connection", () =>
        {
            QuicEngine engine = NewEngine(before: 0);
            using var raw = new RawInitial(9);
            byte[] packet = raw.PacketFor(Hello(raw));

            foreach (bool requireToken in new[] { false, true })
            {
                Assert.True(CheckResult(engine, Ipv4(port: 0), packet, requireToken) < 0, "an IPv4 one was taken");
                Assert.True(CheckResult(engine, Ipv6(port: 0), packet, requireToken) < 0, "an IPv6 one was taken");
            }
            Assert.True(CheckResult(engine, Ipv4(port: 1), packet, requireToken: false) == 0, "the control, from port 1, was not");
        });
    }

    // ---- fixtures -----------------------------------------------------------------------------

    /// <summary>An HTTP/3 server on one reactor that counts the connections built, and those that have ended.</summary>
    private sealed class Server
    {
        private int _started;
        private int _ended;

        public int Port { get; }
        public int Started => Volatile.Read(ref _started);
        public int Ended => Volatile.Read(ref _ended);

        public Server(int before, int handshakeTimeoutMs = 10_000, Func<QuicConnection, Task>? handle = null)
        {
            handle ??= static conn => new Nghttp3Connection(conn).RunAsync(static _ => Nghttp3Response.Text("ok"));
            Port = TestServer.StartDatagram(
                onDatagram: null,
                quicFactory: NewEngine(before, handshakeTimeoutMs).CreateFactory(),
                quicHandle: async conn =>
                {
                    Interlocked.Increment(ref _started);
                    await handle(conn);
                    Interlocked.Increment(ref _ended);
                }).UdpPort;
        }
    }

    private static QuicEngine NewEngine(int before, int handshakeTimeoutMs = 10_000, uint cidLength = 8)
    {
        (string cert, string key) = TestCert.Ensure();
        return TestServer.Own(new QuicEngine(cert, key, cidLength: cidLength, alpn: ["h3"], handshakeTimeoutMs: handshakeTimeoutMs)
        {
            OpenHandshakesBeforeRetry = before,
        });
    }

    private static byte[] Hello(RawInitial raw) => QuicSniHostileTests.Hello(raw, [("localhost", 0)]);

    /// <summary>An Initial the server can't open: its protection is broken.</summary>
    private static byte[] Unreadable(RawInitial raw)
    {
        byte[] packet = raw.PacketFor(Hello(raw));
        packet[^1] ^= 0xff;
        return packet;
    }

    private static void AssertAnswered(RawInitial raw, string who)
    {
        RawInitial.Reply reply = raw.Exchange(Hello(raw));
        Assert.True(reply.SawServerHello && !reply.SawRetry, $"{who}: the server {QuicSniHostileTests.Describe(reply)}");
    }

    private static void AssertAsked(int port, string who)
    {
        using var raw = new RawInitial(port);
        RawInitial.Reply reply = raw.Exchange(Hello(raw));
        Assert.True(reply.SawRetry, $"{who}: the server {QuicSniHostileTests.Describe(reply)}");
    }

    private static void AssertServed(int port)
    {
        using var client = new H3TestClient("127.0.0.1", port);
        client.Connect();
        Assert.True(client.CompleteHandshake(10_000), "a real client's handshake did not finish");
        Assert.Equal(200, client.Get("/", 10_000).Status);
    }

    private static string[] Lines(StderrCapture log) =>
        [.. log.Text.Split('\n').Where(static line => line.StartsWith("[ioxide.", StringComparison.Ordinal))];

    private static byte[] Ipv4(ushort port)
    {
        byte[] address = new byte[16];
        BinaryPrimitives.WriteUInt16LittleEndian(address, 2);   // AF_INET
        BinaryPrimitives.WriteUInt16BigEndian(address.AsSpan(2), port);
        address[4] = 127;
        address[7] = 1;
        return address;
    }

    private static byte[] Ipv6(ushort port)
    {
        byte[] address = new byte[28];
        BinaryPrimitives.WriteUInt16LittleEndian(address, 10);   // AF_INET6
        BinaryPrimitives.WriteUInt16BigEndian(address.AsSpan(2), port);
        address[23] = 1;
        return address;
    }

    /// <summary>The packet to answer with: empty when the client's starts a connection.</summary>
    private static byte[] Check(QuicEngine engine, byte[] address, byte[] packet, bool requireToken,
        double seconds = 100, uint shard = 0, uint shardCount = 1)
    {
        byte[] answer = new byte[256];
        int length = CheckResult(engine, address, packet, requireToken, seconds, shard, shardCount, answer);
        Assert.True(length >= 0, "the packet was dropped");
        return answer[..length];
    }

    private static unsafe int CheckResult(QuicEngine engine, byte[] address, byte[] packet, bool requireToken,
        double seconds = 100, uint shard = 0, uint shardCount = 1, byte[]? answer = null)
    {
        answer ??= new byte[256];
        fixed (byte* a = address)
        fixed (byte* p = packet)
        fixed (byte* d = answer)
        {
            return (int)iq_check_initial(Handle(engine), a, (nuint)address.Length, p, (nuint)packet.Length, requireToken ? 1 : 0,
                shard, shardCount, (ulong)(seconds * 1_000_000_000), d, (nuint)answer.Length);
        }
    }

    [DllImport("ioxide_ngtcp2")]
    private static extern unsafe nint iq_check_initial(nint engine, void* remote, nuint remoteLength, byte* packet, nuint packetLength,
        int requireToken, uint shard, uint shardCount, ulong ts, byte* dest, nuint destLength);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_engine")]
    private static extern ref nint Handle(QuicEngine engine);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "CloseFromEngine")]
    private static extern void CloseFromEngine(QuicEngineConnection conn, int liberr);

    [UnsafeAccessor(UnsafeAccessorKind.Constructor)]
    private static extern UdpDatagram NewDatagram(int socketFd, ushort localPort, nint peerAddr, int peerAddrLen,
        ReadOnlySpan<byte> payload, int groSegmentSize, byte tos);
}
