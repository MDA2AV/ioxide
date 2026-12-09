using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using ioxide;
using ioxide.tls;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A <see cref="TlsSession"/> its application never disposes is disposed when its connection ends, on the connection's
/// reactor: the connection holds the session made for its current life until the session's own Dispose. What is asserted
/// is read off the session and the connection, never left to the GC.
/// </summary>
internal static class SessionEndTests
{
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_disposed")]
    private static extern ref bool DisposedOf(TlsSession session);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handle")]
    private static extern ref GCHandle HandleOf(TlsSession session);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "Tls")]
    private static extern ref TlsSession? SessionOf(TcpConnection conn);

    public static void Register(Runner runner, bool ktls)
    {
        (string Name, bool Tx, bool Rx, bool Skip)[] modes =
        [
            ("BoringSSL", false, false, false),
            ("kTLS send", true, false, !ktls),
            ("kTLS both ways", true, true, !ktls),
        ];

        foreach ((string mode, bool tx, bool rx, bool skip) in modes)
        {
            runner.Test($"lifetime ({mode}): a session its handler never disposes is disposed when its connection ends, and its handle freed", () =>
            {
                var lives = new BlockingCollection<Life>();
                (int port, Reactor reactor, _) = Start(tx, rx, lives, Raw);
                using (RawTlsStream client = Connect(port))
                {
                    Assert.Equal("ok\n", Exchange(client, "hi\n"));
                }
                Life life = Take(lives, tx, rx);
                AwaitEnd(reactor);
                AssertDisposed(life.Session, "the connection");
            }, skip);

            runner.Test($"lifetime ({mode}): a session used after its connection's end throws ObjectDisposedException, and what its handshake captured stays readable", () =>
            {
                var lives = new BlockingCollection<Life>();
                (int port, Reactor reactor, _) = Start(tx, rx, lives, Raw);
                using (RawTlsStream client = Connect(port))
                {
                    Assert.Equal("ok\n", Exchange(client, "hi\n"));
                }
                Life life = Take(lives, tx, rx);
                AwaitEnd(reactor);
                AssertDisposed(life.Session, "the connection");

                Assert.Throws<ObjectDisposedException>(() => _ = life.Session.NegotiatedProtocolVersion);
                Assert.Throws<ObjectDisposedException>(() => _ = life.Session.NegotiatedCipherSuiteId);
                Assert.Throws<ObjectDisposedException>(() => DecryptOne(life.Session));
                Assert.Throws<ObjectDisposedException>(() => life.Session.Write(life.Conn, "late"u8));
                Assert.Equal(tx, life.Session.KernelTx);
            }, skip);

            // An exception escapes the handler before the code that disposes its pipe runs.
            runner.Test($"lifetime ({mode}): a TLS pipe its handler drops, faulting, without disposing it leaves its session to the connection's end, which disposes it", () =>
            {
                using var stderr = new StderrCapture();
                var lives = new BlockingCollection<Life>();
                (int port, Reactor reactor, _) = Start(tx, rx, lives, PipeThenFault);
                using (RawTlsStream client = Connect(port))
                {
                    Assert.Equal("ok\n", Exchange(client, "hi\n"));
                }
                Life life = Take(lives, tx, rx);
                AwaitEnd(reactor);
                Assert.True(stderr.Text.Contains("IOX-TCP-002", StringComparison.Ordinal), $"the handler never faulted: [{stderr.Text}]");
                AssertDisposed(life.Session, "the pipe's connection");
            }, skip);

            runner.Test($"lifetime ({mode}): a session its handler disposed is let go of by its connection there, so the connection's end disposes it no more", () =>
            {
                var lives = new BlockingCollection<Life>();
                (int port, Reactor reactor, _) = Start(tx, rx, lives, RawThenDispose);
                using (RawTlsStream client = Connect(port))
                {
                    Assert.Equal("ok\n", Exchange(client, "hi\n"));
                }
                Life life = Take(lives, tx, rx);
                AwaitEnd(reactor);
                Assert.Equal("let go", life.Seen);
                AssertDisposed(life.Session, "the connection");
            }, skip);

            runner.Test($"lifetime ({mode}): a pooled connection's next life keeps its own session, the last one's disposed with the last life", () =>
            {
                var lives = new BlockingCollection<Life>();
                (int port, Reactor reactor, _) = Start(tx, rx, lives, Raw);
                // The harness's probe, accepted and recycled: from here one pooled connection serves each client in turn.
                Assert.True(SpinWait.SpinUntil(() => Moves.SlotsOn(reactor) > 0 && Moves.LiveOn(reactor) == 0, 10_000),
                    "the harness's probe was never recycled");

                using (RawTlsStream first = Connect(port))
                {
                    Assert.Equal("ok\n", Exchange(first, "hi\n"));
                }
                Life last = Take(lives, tx, rx);
                AwaitEnd(reactor);
                AssertDisposed(last.Session, "the first life");

                using RawTlsStream second = Connect(port);
                Life next = Take(lives, tx, rx);
                Assert.True(ReferenceEquals(next.Conn, last.Conn), "the second client was not given the first one's pooled connection, so no life followed another");

                // The last life's session, disposed again by an application that kept it, on the reactor as a session's must be.
                Moves.On(reactor, () => last.Session.Dispose());
                Assert.True(ReferenceEquals(SessionOf(next.Conn), next.Session), "the connection no longer holds the session of its life");
                Assert.True(!Disposed(next.Session), "the next life's session was disposed");
                Assert.Equal("ok\n", Exchange(second, "hi\n"));

                second.Dispose();
                AwaitEnd(reactor);
                AssertDisposed(next.Session, "the second life");
            }, skip);
        }

        runner.Test("lifetime (moved): a session its handler never disposes goes along with its connection, and the reactor it ends on disposes it", () =>
        {
            var lives = new BlockingCollection<Life>();
            var services = new TlsService[2];
            using var fleet = new MoveFleet(2, async conn =>
            {
                TlsSession session;
                try
                {
                    session = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                }
                catch (IOException)
                {
                    return;   // one that came to the other reactor, and was dropped
                }
                var life = new Life(conn, session);
                lives.Add(life);
                await Raw(life);
            }, null, (i, reactor) => services[i] = TlsService.Start(reactor, Options(kernelTx: false, kernelRx: false)));

            (Socket socket, TcpConnection conn) = fleet.Connect();
            using (RawTlsStream client = Handshake(RawTlsStream.Over(socket)))
            {
                Life life = Take(lives);
                Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn) && !conn.Pinned, 5_000),
                    "the handler never got to wait");
                Moves.To(conn, fleet.B);
                Assert.Equal("ok\n", Exchange(client, "hi\n"));   // the session came along

                client.Dispose();
                MoveFleet.AwaitLive(fleet.B, 0);
                MoveFleet.AwaitLive(fleet.A, 0);
                AssertDisposed(life.Session, "the moved connection");
            }
        });

        // Its stop ends every connection, whose handler returns, and the connection is recycled before the reactor is down.
        runner.Test("lifetime (stop): the session of a connection the reactor's stop ends, which its handler never disposes, is disposed by the time the reactor has stopped", () =>
        {
            var lives = new BlockingCollection<Life>();
            (int port, Reactor reactor, Thread thread) = Start(kernelTx: false, kernelRx: false, lives, Raw);
            using RawTlsStream client = Connect(port);
            Life life = Take(lives);
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(life.Conn), 5_000), "the handler never got to wait");

            reactor.Stop();
            Assert.True(thread.Join(10_000), "the stop never ended");
            AssertDisposed(life.Session, "the stopped reactor's connection");
        });
    }

    /// <summary>A connection's life, as its handler saw it once its handshake was done.</summary>
    private sealed class Life(TcpConnection conn, TlsSession session)
    {
        public TcpConnection Conn => conn;

        public TlsSession Session => session;

        // What the handler saw where a test has it look, written on the reactor before its connection ends.
        public volatile string? Seen;
    }

    // One reactor whose handler hands each life that got past its handshake to the test, then serves it.
    private static (int Port, Reactor Reactor, Thread Thread) Start(bool kernelTx, bool kernelRx, BlockingCollection<Life> lives,
        Func<Life, Task> serve)
    {
        TlsOptions options = Options(kernelTx, kernelRx);
        return TestServer.StartConfigured(async conn =>
        {
            TlsSession session;
            try
            {
                session = await conn.Reactor.GetService<TlsService>()!.AcceptAsync(conn);
            }
            catch (IOException)
            {
                return;   // the harness probes the port with a raw TCP connection, which fails the handshake
            }
            var life = new Life(conn, session);
            lives.Add(life);
            await serve(life);
        }, new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 8 },
        }, r => TlsService.Start(r, options));
    }

    private static TlsOptions Options(bool kernelTx, bool kernelRx)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        return new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx, KernelRx = kernelRx };
    }

    // Says "ready" once its handshake is done, so nothing the client sends rides in with its Finished, then answers each line
    // with "ok" until its client closes. It never disposes its session.
    private static async Task Raw(Life life)
    {
        TcpConnection conn = life.Conn;
        TlsSession session = life.Session;
        session.Write(conn, "ready\n"u8);
        await conn.FlushAsync();
        while (true)
        {
            RecvSnapshot snapshot = await conn.ReadAsync();
            bool line = false;
            while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
            {
                if (item.HasBuffer)
                {
                    line |= EndsLine(session, item);
                    conn.ReturnBuffer(in item);
                }
            }
            if (line)
            {
                session.Write(conn, "ok\n"u8);
                await conn.FlushAsync();
            }
            if (snapshot.IsClosed || session.Closed)
            {
                return;
            }
        }
    }

    private static unsafe bool EndsLine(TlsSession session, in SpscRecvRing.Item item)
        => session.Decrypt(item.Ptr, item.Len).IndexOf((byte)'\n') >= 0;

    // Raw, then the handler disposes its session itself, on the reactor, and looks at whether its connection still holds it.
    private static async Task RawThenDispose(Life life)
    {
        await Raw(life);
        life.Session.Dispose();
        life.Seen = SessionOf(life.Conn) is null ? "let go" : "still held";
    }

    // Over a TLS pipe: says "ready", answers a line with "ok", then faults before anything disposes the pipe.
    private static async Task PipeThenFault(Life life)
    {
        var pipe = new TlsConnectionDualPipe(life.Conn, life.Session);
        await pipe.Output.WriteAsync(Encoding.ASCII.GetBytes("ready\n"));
        while (true)
        {
            ReadResult read = await pipe.Input.ReadAsync();
            bool line = read.Buffer.PositionOf((byte)'\n') is not null;
            pipe.Input.AdvanceTo(read.Buffer.End);
            if (line)
            {
                break;
            }
            if (read.IsCompleted)
            {
                return;
            }
        }
        await pipe.Output.WriteAsync(Encoding.ASCII.GetBytes("ok\n"));
        throw new InvalidOperationException("the handler faulted with its TLS pipe in hand");
    }

    // A client of the server's, past its handshake and the server's "ready".
    private static RawTlsStream Connect(int port) => Handshake(RawTlsStream.Connect(port));

    private static RawTlsStream Handshake(RawTlsStream client)
    {
        client.Socket.ReceiveTimeout = 10_000;
        Assert.Equal("ready\n", ReadLine(client));
        return client;
    }

    private static string Exchange(RawTlsStream client, string line)
    {
        client.Write(Encoding.ASCII.GetBytes(line));
        return ReadLine(client);
    }

    private static string ReadLine(RawTlsStream client)
    {
        var line = new StringBuilder();
        var one = new byte[1];
        while (!line.ToString().EndsWith('\n'))
        {
            if (client.Read(one) <= 0)
            {
                return $"the stream ended: {line}";
            }
            line.Append((char)one[0]);
        }
        return line.ToString();
    }

    private static Life Take(BlockingCollection<Life> lives)
    {
        Assert.True(lives.TryTake(out Life? life, 10_000), "no connection got past its handshake");
        return life!;
    }

    // The mode the handshake ended in, which a kTLS case is to run in.
    private static Life Take(BlockingCollection<Life> lives, bool kernelTx, bool kernelRx)
    {
        Life life = Take(lives);
        Assert.True(life.Session.KernelTx == kernelTx && life.Session.KernelRx == kernelRx,
            $"the session's kTLS is send {life.Session.KernelTx}, receive {life.Session.KernelRx}: not the mode asked for");
        return life;
    }

    // Its connections have all ended: each was recycled, past its handler's end and the reactor's.
    private static void AwaitEnd(Reactor reactor)
        => Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 10_000),
            $"the reactor still holds {Moves.LiveOn(reactor)} connections: one never ended");

    private static bool Disposed(TlsSession session) => Volatile.Read(ref DisposedOf(session));

    private static unsafe void DecryptOne(TlsSession session)
    {
        byte* record = stackalloc byte[16];
        session.Decrypt(record, 16);
    }

    private static void AssertDisposed(TlsSession session, string whose)
    {
        Assert.True(SpinWait.SpinUntil(() => Disposed(session), 2_000), $"{whose} ended, and its session was never disposed");
        Assert.True(!HandleOf(session).IsAllocated, $"{whose} ended, and its session's handle still roots it");
    }
}
