using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.timer;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// The two refs, the reactor's and the handler's, against a handler that lets go twice: a release in its body and another
/// in a finally. DecRef releases once per life (#242), so the second call is harmless while the reactor still holds its
/// ref. But the connection can be recycled between the two calls: by the handler's first release, once its peer has
/// closed, or by the reactor's own, once the peer closes on the first release's FIN. The second call then lands on the
/// pooled object, and must take nothing: not from the object, whose refs stay at 0, nor from the life after it, the next
/// client's, whose own release would then do nothing: no FIN, and the connection never recycled (#667).
/// </summary>
internal static class TwoRefsTests
{
    private const int GraceMs = 3_000;

    private sealed record Life(TcpConnection Conn)
    {
        public volatile bool Done;
        public volatile bool OffTheReactor;
        public volatile bool RecycledBetween;
        public volatile int RefsBeforeTheSecond = int.MinValue;
        public volatile int RefsAfterTheSecond = int.MinValue;
    }

    // What the second release did to the pooled object, which the next life can't show: its accept sets the refs again.
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_refs")]
    private static extern ref int RefsOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_Generation")]
    private static extern int GenerationOf(TcpConnection conn);

    public static void Register(Runner runner)
    {
        bool noIncremental = !TestServer.KernelAtLeast(6, 12);
        foreach (bool incremental in new[] { false, true })
        {
            string mode = incremental ? "ring per connection" : "shared ring";
            runner.Test($"refs: a handler that lets go twice after its peer closed leaves the next life of its connection its own release ({mode})", () =>
            {
                var lives = new ConcurrentQueue<Life>();
                (int port, Reactor reactor) = Start(lives, ReleaseTwiceAfterThePeerClosed, incremental);

                Life life = FirstLife(Connect(port), lives);
                Assert.True(life.RecycledBetween, "control: the first release did not recycle the connection there and then, so this proves nothing");
                NextLifeIsReleased(Connect(port), lives, reactor);
            }, skip: incremental && noIncremental);

            runner.Test($"refs: a handler that answers, lets go, and lets go again once its peer closed on the FIN and the reactor recycled the connection, leaves the next life its own release ({mode})", () =>
            {
                var lives = new ConcurrentQueue<Life>();
                (int port, Reactor reactor) = Start(lives, AnswerReleaseAndAgainPastTheReactorsRecycle, incremental);

                Life life = FirstLife(Connect(port), lives, readsTheAnswer: true);
                Assert.True(life.RecycledBetween, "control: the reactor did not recycle the connection between the two releases, so this proves nothing");
                NextLifeIsReleased(Connect(port), lives, reactor);
            }, skip: incremental && noIncremental);
        }

        runner.Test("refs: a handler that lets go twice after its peer closed, off the reactor's thread and past the recycle its first release queued, leaves the next life its own release", () =>
        {
            var lives = new ConcurrentQueue<Life>();
            (int port, Reactor reactor) = Start(lives, ReleaseTwiceOffTheReactor, incremental: false);

            Life life = FirstLife(Connect(port), lives);
            Assert.True(life.OffTheReactor, "control: the handler let go on the reactor's thread, so this proves nothing about another");
            Assert.True(life.RecycledBetween, "control: the second release came before the recycle the first had queued, so this proves nothing");
            NextLifeIsReleased(Connect(port), lives, reactor);
        });

        runner.Test("refs: a handler that lets go after its peer closed, throws, and lets go again in a finally leaves the next life its own release, and so does the fault path", () =>
        {
            var lives = new ConcurrentQueue<Life>();
            (int port, Reactor reactor) = Start(lives, ReleaseThrowAndReleaseAgain, incremental: false);

            Life life = FirstLife(Connect(port), lives);
            Assert.True(life.RecycledBetween, "control: the first release did not recycle the connection there and then, so this proves nothing");
            NextLifeIsReleased(Connect(port), lives, reactor);
        });

        foreach ((string mode, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            runner.Test($"refs: a handler that lets go twice after its peer closed, on the reactor its connection moved to, leaves the next life there its own release ({mode})", () =>
            {
                var lives = new ConcurrentQueue<Life>();
                using var fleet = new MoveFleet(2, conn => Serve(conn, lives, ReleaseTwiceAfterThePeerClosed), config());
                (Socket first, TcpConnection conn) = fleet.Connect();   // its handler waits in its first read
                Moves.To(conn, fleet.B);
                Life life = FirstLife(first, lives);
                Assert.True(life.RecycledBetween, "control: the first release did not recycle the connection there and then, so this proves nothing");

                (Socket second, TcpConnection again) = fleet.Connect(fleet.B);
                Assert.True(ReferenceEquals(conn, again),
                    "control: the next life on the second reactor is not the connection that moved there, so this proves nothing");
                NextLifeIsReleased(second, lives, fleet.B);
            }, skip);
        }

        runner.Test("refs: control: a handler that lets go twice while the reactor still holds its ref leaves the next life its own release", () =>
        {
            var lives = new ConcurrentQueue<Life>();
            (int port, Reactor reactor) = Start(lives, ReleaseTwiceWhileParked, incremental: false);

            FirstLife(Connect(port), lives);
            NextLifeIsReleased(Connect(port), lives, reactor);
        });
    }

    private static (int Port, Reactor Reactor) Start(ConcurrentQueue<Life> lives, Func<TcpConnection, Life, Task> firstLife,
        bool incremental)
    {
        (int port, Reactor reactor, _) = TestServer.StartConfigured((_, conn) => Serve(conn, lives, firstLife), new ServerConfig
        {
            RecvBufferSize = 1024,
            RecvSlots = 64,
            Incremental = incremental ? new IncrementalOptions { MaxConnections = 8, RecvSlots = 8, RecvBufferSize = 1024 } : null,
            Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 1, RecvQueueEntries = 64, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        });

        // The harness's listen probe is accepted and recycled into the pool before the first client comes.
        Assert.True(SpinWait.SpinUntil(() => Moves.SlotsOn(reactor) >= 1 && Moves.LiveOn(reactor) == 0, GraceMs),
            "the harness's listen probe was never recycled into the pool");
        return (port, reactor);
    }

    // The first byte a client sends says which life it is.
    private static async Task Serve(TcpConnection conn, ConcurrentQueue<Life> lives, Func<TcpConnection, Life, Task> firstLife)
    {
        int command;
        RecvSnapshot snapshot;
        do
        {
            snapshot = await conn.ReadAsync();
            command = FirstByte(conn, snapshot);
        }
        while (command < 0 && !snapshot.IsClosed);

        if (command < 0)
        {
            conn.DecRef();   // the harness's listen probe, or a client that came to the other reactor
            return;
        }

        var life = new Life(conn);
        lives.Enqueue(life);
        if (command == '1')
        {
            await firstLife(conn, life);
            return;
        }

        // Every later life: answer, and let go once, as a handler should.
        try
        {
            conn.Write("ok"u8);
            await conn.FlushAsync();
        }
        finally
        {
            conn.DecRef();
        }
    }

    // Between two operations when its peer closes - in a timer's wait, as it could be in a query on the reactor's own
    // database connection - so no read is parked for the close to resume inline: the reactor lets go first, and the
    // handler's first release, back on the reactor's thread, recycles the connection there and then.
    private static async Task ReleaseTwiceAfterThePeerClosed(TcpConnection conn, Life life)
    {
        var timer = new RingTimer(Reactor.Current!);
        try
        {
            while (!conn.IsClosed)
            {
                await timer.DelayAsync(5);
            }
            conn.DecRef();
            life.RecycledBetween = !conn.IsClosed;   // Clear() opened it again
        }
        finally
        {
            ReleaseAgain(conn, life);
        }
    }

    // The common shape: it answers and lets go while its peer is still there, so the peer gets a FIN and the reactor's ref
    // keeps the connection, then awaits something else, a log write or a query, and lets go again in a finally. Meanwhile
    // the peer closes on the FIN, and the reactor's own release recycles the connection.
    private static async Task AnswerReleaseAndAgainPastTheReactorsRecycle(TcpConnection conn, Life life)
    {
        var timer = new RingTimer(Reactor.Current!);
        int generation = GenerationOf(conn);
        try
        {
            conn.Write("ok"u8);
            await conn.FlushAsync();
            conn.DecRef();
            for (int waited = 0; waited < GraceMs && GenerationOf(conn) == generation; waited += 5)
            {
                await timer.DelayAsync(5);
            }
            life.RecycledBetween = GenerationOf(conn) != generation;
        }
        finally
        {
            ReleaseAgain(conn, life);
        }
    }

    // The same as the first, off the reactor's thread, where a handler goes on after awaiting a task that isn't the
    // reactor's: its first release queues the recycle, and the second waits for all of it. Clear() opens the connection
    // again before it is done, so the second also waits for the end of the reactor's pass that ran it.
    private static async Task ReleaseTwiceOffTheReactor(TcpConnection conn, Life life)
    {
        try
        {
            while (!conn.IsClosed)
            {
                await Task.Delay(5);
            }
            Reactor reactor = conn.Reactor;
            life.OffTheReactor = !reactor.OnReactorThread;
            conn.DecRef();
            life.RecycledBetween = SpinWait.SpinUntil(() => !conn.IsClosed, GraceMs);
            Moves.On(reactor, static () => { });
        }
        finally
        {
            ReleaseAgain(conn, life);
        }
    }

    // #242's shape once its peer has closed: it lets go, which recycles the connection there and then, throws, and lets go
    // again in a finally. The fault path's release follows, for a life that has ended.
    private static async Task ReleaseThrowAndReleaseAgain(TcpConnection conn, Life life)
    {
        var timer = new RingTimer(Reactor.Current!);
        try
        {
            while (!conn.IsClosed)
            {
                await timer.DelayAsync(5);
            }
            conn.DecRef();
            life.RecycledBetween = !conn.IsClosed;
            throw new InvalidOperationException("a handler's own fault, after it let go");
        }
        finally
        {
            ReleaseAgain(conn, life);
        }
    }

    // Parked in a read when its peer closes: the close resumes it inline, before the reactor lets go.
    private static async Task ReleaseTwiceWhileParked(TcpConnection conn, Life life)
    {
        try
        {
            RecvSnapshot snapshot;
            do
            {
                snapshot = await conn.ReadAsync();
                FirstByte(conn, snapshot);
            }
            while (!snapshot.IsClosed);
            conn.DecRef();
        }
        finally
        {
            ReleaseAgain(conn, life);
        }
    }

    // The second release, which takes nothing: the refs stay as they were, the pooled object's or the life's.
    private static void ReleaseAgain(TcpConnection conn, Life life)
    {
        life.RefsBeforeTheSecond = RefsOf(conn);
        conn.DecRef();
        life.RefsAfterTheSecond = RefsOf(conn);
        life.Done = true;
    }

    // The first client sends '1' and leaves: at once, or once it has read the answer and the FIN of the first release.
    private static Life FirstLife(Socket first, ConcurrentQueue<Life> lives, bool readsTheAnswer = false)
    {
        using (first)
        {
            first.Send("1"u8);
            Assert.True(SpinWait.SpinUntil(() => lives.Count == 1, GraceMs), "the first life never started");
            if (readsTheAnswer)
            {
                Answered(first, "the first life");
                Assert.True(EndedWithin(first, GraceMs), "the first life's release sent no FIN");
            }
        }

        // Its peer gone, it is released twice and recycled into the pool.
        Life life = lives.ToArray()[0];
        Assert.True(SpinWait.SpinUntil(() => life.Done, GraceMs), "the first life's handler never let go");
        Assert.True(life.RefsAfterTheSecond == life.RefsBeforeTheSecond,
            $"the second release was not ignored: refs {life.RefsBeforeTheSecond} before it, {life.RefsAfterTheSecond} after");
        Thread.Sleep(100);
        int pooled = RefsOf(life.Conn);
        Assert.True(pooled == 0, $"the pooled object holds refs {pooled}, not 0");
        return life;
    }

    private static void NextLifeIsReleased(Socket second, ConcurrentQueue<Life> lives, Reactor reactor)
    {
        using (second)
        {
            second.Send("2"u8);
            Answered(second, "the next life");

            Life[] all = lives.ToArray();
            Assert.True(all.Length == 2 && ReferenceEquals(all[0].Conn, all[1].Conn),
                "control: the two lives were not served by one pooled object, so this proves nothing about reuse");

            Assert.True(EndedWithin(second, GraceMs), "the next life's release sent no FIN: its handler's DecRef was taken already");
        }

        Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, GraceMs),
            $"the next life was never recycled once its peer closed: {Moves.LiveOn(reactor)} connection(s) still live");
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
