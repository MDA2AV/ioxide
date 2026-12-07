using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// The handler's ref is the reactor's to release, once, when the handler's task ends: returned or thrown, on the reactor
/// thread or off it (#667). With one pooled object, every life after the first is served by the same object, so a release
/// taken twice or from the wrong life shows: refs below 0 on the pooled object, or a next life that never ends (no FIN,
/// never recycled).
/// </summary>
internal static class HandlerRefTests
{
    private const int GraceMs = 3_000;
    private const int Lives = 40;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_refs")]
    private static extern ref int RefsOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "MarkClosed")]
    private static extern void MarkClosed(TcpConnection conn);

    public static void Register(Runner runner)
    {
        foreach ((string how, Func<TcpConnection, Task> end) in Ends())
        {
            runner.Test($"handler ref: a handler that {how} is let go of once, and every next life of its connection gets its own release", () =>
            {
                var served = new ConcurrentQueue<TcpConnection>();
                (int port, Reactor reactor) = Start(async conn =>
                {
                    if (await Answer(conn))
                    {
                        served.Enqueue(conn);
                        await end(conn);
                    }
                });

                for (int i = 0; i < Lives; i++)
                {
                    using (Socket client = Connect(port))
                    {
                        client.Send("1"u8);
                        Answered(client, $"life {i}");
                        Assert.True(EndedWithin(client, GraceMs), $"life {i}: the handler's end sent no FIN");
                    }
                    AssertRecycled(reactor, served, $"life {i}");
                }
                Assert.True(served.Distinct().Count() == 1, "control: the lives were not served by one pooled object, so this proves nothing about reuse");
            });
        }

        runner.Test("handler ref: a handler that throws before its first await is let go of, and the next life gets its own release", () =>
        {
            var served = new ConcurrentQueue<TcpConnection>();
            (int port, Reactor reactor) = Start(conn =>
            {
                served.Enqueue(conn);
                throw new InvalidOperationException("thrown before any await (test)");
            });

            for (int i = 0; i < 3; i++)
            {
                using (Socket client = Connect(port))
                {
                    Assert.True(EndedWithin(client, GraceMs), $"life {i}: the throw sent no FIN");
                }
                AssertRecycled(reactor, served, $"life {i}");
            }
        });

        runner.Test("handler ref: a handler that ends on the thread pool is let go of on its reactor, behind what it posted there", () =>
        {
            var refsSeen = new ConcurrentQueue<int>();
            var offReactor = new ConcurrentQueue<bool>();
            var served = new ConcurrentQueue<TcpConnection>();
            (int port, Reactor reactor) = Start(async conn =>
            {
                if (!await Answer(conn))
                {
                    return;
                }
                served.Enqueue(conn);
                await Task.Run(static () => { });   // and resumes there
                offReactor.Enqueue(!conn.Reactor.OnReactorThread);
                conn.RingHost.ScheduleOnReactor(c => refsSeen.Enqueue(RefsOf((TcpConnection)c!)), conn);
            });

            using (Socket client = Connect(port))
            {
                client.Send("1"u8);
                Answered(client, "the handler");
                Assert.True(EndedWithin(client, GraceMs), "the handler's end sent no FIN");
            }
            AssertRecycled(reactor, served, "the connection");
            Assert.True(offReactor.TryDequeue(out bool off) && off, "control: the handler did not end off the reactor, so this proves nothing");
            Assert.True(refsSeen.TryDequeue(out int refs) && refs == 2,
                $"what the handler posted before it ended ran after its release (refs {refs}, not 2)");
        });

        // A handler that posts its connection's teardown (MarkClosed, and ShutdownWrite over TLS) to the reactor, and then
        // returns on the reactor thread. With the peer's close in the same batch, a release made inline recycled the
        // connection before the posts ran, and the MarkClosed closed the pooled object, which the next client accepted into
        // it then started with.
        runner.Test("handler ref: what a handler posts to its reactor just before it ends there runs on its own connection, not the next one", () =>
        {
            using var aEnded = new SemaphoreSlim(0);
            (int port, Reactor reactor) = Start(async conn =>
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                int first = FirstByte(conn, snapshot);
                if (first == 'A')
                {
                    conn.Reactor.ScheduleOnReactor(static c => MarkClosed((TcpConnection)c!), conn);
                    aEnded.Release();
                    return;   // on the reactor thread, the MarkClosed still queued
                }

                while (true)
                {
                    if (first == 'B')
                    {
                        conn.Write("ok"u8);
                        await conn.FlushAsync();
                    }
                    if (snapshot.IsClosed)
                    {
                        return;
                    }
                    snapshot = await conn.ReadAsync();
                    first = FirstByte(conn, snapshot);
                }
            });

            for (int round = 0; round < 10; round++)
            {
                using (Socket a = Connect(port))
                {
                    Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 1, GraceMs), $"round {round}: A was never accepted");
                    using (Moves.Hold(reactor))
                    {
                        // Into one batch: A's last bytes, then its close.
                        a.Send("A"u8);
                        a.Shutdown(SocketShutdown.Send);
                        Thread.Sleep(20);
                    }
                    Assert.True(aEnded.Wait(GraceMs), $"round {round}: A's handler never ended");
                    Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, GraceMs), $"round {round}: A was never recycled");
                }

                using Socket b = Connect(port);   // into A's pooled object, past the pass that ran A's post
                b.Send("B"u8);
                Answered(b, $"round {round}: B, accepted into A's object,");
            }
        });

        runner.Test("handler ref: DecRef does nothing: a handler that calls it twice, then answers, is let go of when it returns", () =>
        {
            var refsAfter = new ConcurrentQueue<int>();
            var served = new ConcurrentQueue<TcpConnection>();
            (int port, Reactor reactor) = Start(async conn =>
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                if (FirstByte(conn, snapshot) < 0)
                {
                    return;
                }
                served.Enqueue(conn);
#pragma warning disable CS0618   // what it is kept for: handlers written against it
                conn.DecRef();
                conn.DecRef();
#pragma warning restore CS0618
                refsAfter.Enqueue(RefsOf(conn));
                conn.Write("ok"u8);
                await conn.FlushAsync();
            });

            using (Socket client = Connect(port))
            {
                client.Send("1"u8);
                Answered(client, "a handler that called DecRef");
                Assert.True(EndedWithin(client, GraceMs), "the handler's end sent no FIN");
            }
            AssertRecycled(reactor, served, "the connection");
            Assert.True(refsAfter.TryDequeue(out int refs) && refs == 2, $"DecRef took a ref: {refs} left of 2");
        });

        foreach ((string mode, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            runner.Test($"handler ref: a handler that throws on the reactor its connection moved to is let go of there, and the next life there gets its own release ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, async conn =>
                {
                    if (await Answer(conn))
                    {
                        throw new InvalidOperationException("thrown after a move (test)");
                    }
                }, config());
                (Socket first, TcpConnection conn) = fleet.Connect();   // its handler waits in its first read
                Moves.To(conn, fleet.B);
                using (first)
                {
                    first.Send("1"u8);
                    Answered(first, "the moved connection");
                    Assert.True(EndedWithin(first, GraceMs), "the throw on the second reactor sent no FIN");
                }
                MoveFleet.AwaitLive(fleet.B, 0);
                Thread.Sleep(20);
                Assert.True(RefsOf(conn) == 0, $"the pooled object holds refs {RefsOf(conn)}, not 0");

                (Socket second, TcpConnection again) = fleet.Connect(fleet.B);
                Assert.True(ReferenceEquals(conn, again),
                    "control: the next life on the second reactor is not the connection that moved there, so this proves nothing");
                using (second)
                {
                    second.Send("2"u8);
                    Answered(second, "the next life");
                    Assert.True(EndedWithin(second, GraceMs), "the next life's end sent no FIN");
                }
                MoveFleet.AwaitLive(fleet.B, 0);

                // The throws are this test's own; the fleet fails a test on any other.
                while (fleet.Faults.TryDequeue(out Exception? fault))
                {
                    Assert.True(fault is InvalidOperationException { Message: "thrown after a move (test)" }, $"a handler failed: {fault}");
                }
            }, skip);
        }
    }

    // Every way a handler's task can end once it has answered.
    private static IEnumerable<(string How, Func<TcpConnection, Task> End)> Ends()
    {
        yield return ("returns", static _ => Task.CompletedTask);
        yield return ("throws on the reactor", static _ => throw new InvalidOperationException("thrown on the reactor (test)"));
        yield return ("returns on the thread pool", static async _ => await Task.Run(static () => { }));
        yield return ("throws on the thread pool", static async _ =>
        {
            await Task.Run(static () => { });
            throw new InvalidOperationException("thrown on the thread pool (test)");
        });
    }

    private static (int Port, Reactor Reactor) Start(Func<TcpConnection, Task> handle)
    {
        (int port, Reactor reactor, _) = TestServer.StartConfigured(conn => handle(conn), new ServerConfig
        {
            RecvBufferSize = 1024,
            RecvSlots = 64,
            Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 1, RecvQueueEntries = 64, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        });

        // The harness's listen probe is accepted and recycled into the pool before the first client comes.
        Assert.True(SpinWait.SpinUntil(() => Moves.SlotsOn(reactor) >= 1 && Moves.LiveOn(reactor) == 0, GraceMs),
            "the harness's listen probe was never recycled into the pool");
        return (port, reactor);
    }

    // Reads the client's first byte and answers it: false for the harness's probe, which sends none.
    private static async Task<bool> Answer(TcpConnection conn)
    {
        RecvSnapshot snapshot;
        int first;
        do
        {
            snapshot = await conn.ReadAsync();
            first = FirstByte(conn, snapshot);
        }
        while (first < 0 && !snapshot.IsClosed);

        if (first < 0)
        {
            return false;
        }
        conn.Write("ok"u8);
        await conn.FlushAsync();
        return true;
    }

    private static void AssertRecycled(Reactor reactor, ConcurrentQueue<TcpConnection> served, string who)
    {
        Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, GraceMs),
            $"{who}: never recycled once its peer closed: {Moves.LiveOn(reactor)} connection(s) still live");
        Thread.Sleep(20);
        if (served.TryPeek(out TcpConnection? conn))
        {
            int refs = RefsOf(conn);
            Assert.True(refs == 0, $"{who}: the pooled object holds refs {refs}, not 0");
        }
    }

    private static void Answered(Socket client, string who)
    {
        var answer = new byte[2];
        for (int got = 0; got < answer.Length;)
        {
            int n = client.Receive(answer, got, answer.Length - got, SocketFlags.None);
            Assert.True(n > 0, $"{who} never answered");
            got += n;
        }
        Assert.Equal("ok", Encoding.ASCII.GetString(answer));
    }

    private static int FirstByte(TcpConnection conn, RecvSnapshot snapshot)
    {
        int first = -1;
        while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
        {
            if (item.HasBuffer)
            {
                if (first < 0 && item.Len > 0)
                {
                    first = item.AsSpan()[0];
                }
                conn.ReturnBuffer(in item);
            }
        }
        return first;
    }

    private static Socket Connect(int port)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
            ReceiveTimeout = GraceMs,
            SendTimeout = GraceMs,
        };
        socket.Connect(IPAddress.Loopback, port);
        return socket;
    }

    private static bool EndedWithin(Socket client, int timeoutMs)
    {
        client.ReceiveTimeout = timeoutMs;
        try
        {
            return client.Receive(new byte[16]) == 0;
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionReset)
        {
            return true;
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.TimedOut)
        {
            return false;
        }
    }
}
