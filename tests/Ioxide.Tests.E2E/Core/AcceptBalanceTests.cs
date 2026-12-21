using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpOptions.AcceptBalance"/> next to a reactor kept busy: what the kernel hands that one, it hands on to one
/// with less to do, which serves it from the start.
/// </summary>
internal static class AcceptBalanceTests
{
    public static void Register(Runner runner)
    {
        foreach ((string mode, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            runner.Test($"accept balance: a busy reactor reading its CPU time hands what it accepts to the others, which serve it ({mode})",
                () => HandsOnWhatItAccepts(config(), LoadReading.CpuTime, asleep: false), skip);

            // Out of its loop's wait, with hardly any CPU time: what reading its CPU time reads as idle.
            runner.Test($"accept balance: reading how busy it was, a reactor held up in a handler, asleep off a CPU, reads itself busy and hands what it accepts to the others ({mode})",
                () => HandsOnWhatItAccepts(config(), LoadReading.BusyTime, asleep: true), skip);

            runner.Test($"accept balance: a socket handed on stops counting on its way once it has started on the reactor it went to ({mode})", () =>
            {
                using var fleet = new MoveFleet(3, MoveFleet.Tell, On(RoomForIdle(config())));
                KeepIdle(fleet);
                using var busy = new BusyReactor(fleet.A);
                busy.AwaitReading();

                // Each answered, so started wherever it went, and kept open.
                var clients = new List<Socket>();
                try
                {
                    for (int i = 0; i < 60; i++)
                    {
                        Socket client = Moves.Connect(fleet.Port);
                        clients.Add(client);
                        Assert.Equal($"hello {i:D2}", MoveFleet.Exchange(client, $"hello {i:D2}")[1..]);
                    }
                    long forwarded = fleet.A.AcceptsForwarded;
                    int onTheirWay = PendingHandoffsOf(fleet.Reactors[1]) + PendingHandoffsOf(fleet.Reactors[2]);
                    Assert.True(forwarded > 0 && onTheirWay == 0,
                        $"the busy reactor handed {forwarded} sockets on, each of them answered, and {onTheirWay} still count as on their way");
                }
                finally
                {
                    foreach (Socket client in clients)
                    {
                        client.Dispose();
                    }
                }
            }, skip);

            runner.Test($"accept balance: a reactor that stops with sockets on their way to it closes them, and its stop ends ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, MoveFleet.Tell, On(config()));
                using var busy = new BusyReactor(fleet.A);
                busy.AwaitReading();
                AwaitTick(fleet.B);   // held next, it reads nothing more: this reading counts what it has, the start-up probe too

                var clients = new List<Socket>();
                using (Moves.Hold(fleet.B))
                {
                    LastTickOf(fleet.B) = long.MaxValue / 2;   // held, its tick is never overdue
                    while (fleet.A.AcceptsForwarded < 1)
                    {
                        Assert.True(clients.Count < 200, $"{clients.Count} connections, and none handed on");
                        clients.Add(Moves.Connect(fleet.Port));
                        SpinWait.SpinUntil(() => fleet.A.AcceptsForwarded >= 1, 20);
                    }
                    fleet.B.Stop();
                }

                Assert.True(fleet.Threads[1].Join(5_000), "the stop never ended");
                Assert.Equal(0, Moves.SlotsOn(fleet.B));   // nothing of them was set up there
                int closed = 0;
                foreach (Socket client in clients)
                {
                    closed += ClosedOrServedByA(client) ? 1 : 0;   // one left open, its descriptor with nobody, would time out
                    client.Dispose();
                }
                Assert.True(closed >= 1, "nothing handed on was closed");
                using Socket next = Moves.Connect(fleet.Port);
                Assert.Equal("0alive", MoveFleet.Exchange(next, "alive"));   // kept: the other has gone
            }, skip);
        }

        // Its ticks come between passes, each over two ticks after the last: its readings are as good as any.
        foreach (LoadReading reading in new[] { LoadReading.CpuTime, LoadReading.BusyTime })
        {
            runner.Test($"accept balance: a reactor held in passes longer than two ticks reads itself busy and hands what it accepts to the others ({reading})",
                () => HandsOnWhatItAccepts(MoveFleet.Shared(), reading, asleep: false, holdMs: 600));
        }

        runner.Test("accept balance: a reactor times its loop's wait only while it balances accepts by how busy it was, the default", () =>
        {
            using var on = new MoveFleet(2, MoveFleet.Tell, On());
            using var byCpu = new MoveFleet(2, MoveFleet.Tell, On(options: OpenWith(LoadReading.CpuTime)));
            using var off = new MoveFleet(2, MoveFleet.Tell, MoveFleet.Shared());
            foreach (MoveFleet fleet in new[] { on, byCpu, off })
            {
                for (int i = 0; i < 4; i++)
                {
                    using Socket client = Moves.Connect(fleet.Port);
                    Assert.Equal($"hello {i:D2}", MoveFleet.Exchange(client, $"hello {i:D2}")[1..]);
                }
            }
            AwaitTick(on.A);
            AwaitTick(on.B);
            AwaitTick(byCpu.A);
            long[] waited = [.. new[] { on.A, on.B, byCpu.A, byCpu.B, off.A, off.B }.Select(reactor => Volatile.Read(ref LoopWaitNsOf(reactor)))];
            Assert.True(waited[0] > 0 && waited[1] > 0 && waited.Skip(2).All(ns => ns == 0),
                $"by how busy they were, its reactors timed {waited[0]} and {waited[1]} ns of waits; by CPU time {waited[2]} and {waited[3]}; not balancing, {waited[4]} and {waited[5]}");
        });

        runner.Test("accept balance: a busy reactor hands nothing on before it has run StartAfterMs, and serves what it accepts", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(options: new AcceptBalanceOptions { StartAfterMs = 60_000, MinLifetimeMs = 0 }));
            KeepIdle(fleet);   // else it keeps what it accepts for having no connection open
            using var busy = new BusyReactor(fleet.A);
            busy.AwaitReading();

            int servedByA = 0;
            for (int i = 0; i < 40; i++)
            {
                using Socket client = Moves.Connect(fleet.Port);
                string answer = MoveFleet.Exchange(client, $"hello {i:D2}");
                Assert.Equal($"hello {i:D2}", answer[1..]);
                servedByA += answer[0] == '0' ? 1 : 0;
            }
            Assert.Equal(0L, fleet.A.AcceptsForwarded);
            Assert.True(servedByA > 0, "the kernel gave the busy reactor none of 40");
            BusyReactor.SkipUnlessStill(fleet.A);
        });

        runner.Test("accept balance: in incremental mode a reactor two group ids from its cap is handed two sockets at most", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(MoveFleet.Incremental(room: 64)));
            for (int i = 0; i < 62; i++)
            {
                fleet.Connect(fleet.B);   // kept open: each holds one of its group ids
            }
            using var busy = new BusyReactor(fleet.A);
            busy.AwaitReading();
            AwaitTick(fleet.B);   // its reading counts the two left
            AwaitTick(fleet.A);   // and the busy one plans from it

            var clients = new List<Socket>();
            for (int i = 0; i < 20; i++)
            {
                Socket client = Moves.Connect(fleet.Port);
                clients.Add(client);   // kept open: one served keeps its group id
                try
                {
                    MoveFleet.Exchange(client, "hello");
                }
                catch (Exception e) when (e is SocketException || e.Message.StartsWith("closed after", StringComparison.Ordinal))
                {
                    // the kernel gave it to the full reactor, which shed it
                }
            }
            long forwarded = fleet.A.AcceptsForwarded;
            foreach (Socket client in clients)
            {
                client.Dispose();
            }
            Assert.True(forwarded <= 2, $"the busy reactor handed {forwarded} sockets to one with two group ids left");
            BusyReactor.SkipUnlessStill(fleet.A);
        }, !TestServer.KernelAtLeast(6, 12));

        runner.Test("accept balance: short-lived connections stay where the kernel put them, beside a busy reactor's long-lived ones", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(options: new AcceptBalanceOptions { StartAfterMs = 0 }));   // MinLifetimeMs 4 s
            for (int i = 0; i < 10; i++)
            {
                fleet.Connect(fleet.A);   // long-lived and idle: the busy one's own never end
            }
            using var busy = new BusyReactor(fleet.A);
            busy.AwaitReading();

            // A second for the server to count the short ones ending, wherever they went; then three more.
            var watch = Stopwatch.StartNew();
            long forwardedAtOne = -1;
            int servedByA = 0;
            while (watch.ElapsedMilliseconds < 4_000)
            {
                if (forwardedAtOne < 0 && watch.ElapsedMilliseconds >= 1_000)
                {
                    forwardedAtOne = fleet.A.AcceptsForwarded;
                }
                using Socket client = Moves.Connect(fleet.Port);
                string answer = MoveFleet.Exchange(client, "hi");
                servedByA += forwardedAtOne >= 0 && answer[0] == '0' ? 1 : 0;
            }
            long forwarded = fleet.A.AcceptsForwarded - forwardedAtOne;
            Assert.True(servedByA > 0 && forwarded * 20 <= servedByA,
                $"over the last 3 s the busy reactor handed on {forwarded} short-lived connections and served {servedByA}");
            BusyReactor.SkipUnlessStill(fleet.A);
        });

        runner.Test("accept balance: a reactor with no group id left is handed nothing, and the busy one serves what it accepts itself", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(MoveFleet.Incremental(room: 4)));
            (Socket Client, TcpConnection _)[] onB = Enumerable.Range(0, 4).Select(_ => fleet.Connect(fleet.B)).ToArray();
            Assert.Equal(0, FreeGidsOf(fleet.B)!.Count);
            using var busy = new BusyReactor(fleet.A);
            busy.AwaitReading();

            int servedByA = 0;
            for (int i = 0; i < 100 && servedByA < 5; i++)
            {
                using Socket client = Moves.Connect(fleet.Port);
                try
                {
                    Assert.Equal("0hello", MoveFleet.Exchange(client, "hello"));
                    servedByA++;
                }
                catch (Exception e) when (e is SocketException || e.Message.StartsWith("closed after", StringComparison.Ordinal))
                {
                    // the kernel gave it to the reactor with no room, which shed it
                }
            }
            Assert.True(servedByA == 5, $"the busy reactor served {servedByA} of what it accepted");
            Assert.Equal(0L, fleet.A.AcceptsForwarded);
            BusyReactor.SkipUnlessStill(fleet.A);   // else it had room of its own, and nothing would go anyway
        }, !TestServer.KernelAtLeast(6, 12));

        runner.Test("accept balance: a reactor reads how many of its shared ring's buffers are free, all when idle and fewer by those its handlers hold", () =>
        {
            var hold = new BufferHold();
            var options = new AcceptBalanceOptions { StartAfterMs = 0, MinLifetimeMs = 0, MinFreeBuffersPercent = 0 };   // all it has free it spares
            using var fleet = new MoveFleet(2, hold.Handle, On(MoveFleet.Shared() with { RecvSlots = 64 }, options));
            AwaitSpare(fleet.B, 64);

            hold.Take(fleet, 5);
            AwaitSpare(fleet.B, 64 - 5);

            hold.Release(fleet.B);
            AwaitSpare(fleet.B, 64);
        }, !TestServer.KernelAtLeast(6, 8));

        runner.Test("accept balance: a reactor short of free buffers on its shared ring is handed nothing until they come back, and the busy one serves what it accepts itself", () =>
        {
            var hold = new BufferHold();
            using var fleet = new MoveFleet(2, hold.Handle, On(MoveFleet.Shared() with { RecvSlots = 32 }));   // MinFreeBuffersPercent 25: 8 kept free
            hold.Take(fleet, 25);   // 7 free: one short of what it keeps, and enough to serve what the kernel gives it
            AwaitSpare(fleet.B, -1);
            using var busy = new BusyReactor(fleet.A);
            busy.AwaitReading();

            int servedByA = 0;
            for (int i = 0; i < 100 && servedByA < 5; i++)
            {
                using Socket client = Moves.Connect(fleet.Port);
                servedByA += MoveFleet.Exchange(client, "hello") == "0hello" ? 1 : 0;   // the other serves the rest
            }
            Assert.True(servedByA == 5, $"the busy reactor served {servedByA} of what it accepted");
            Assert.Equal(0L, fleet.A.AcceptsForwarded);
            BusyReactor.SkipUnlessStill(fleet.A);   // else nothing would go anyway

            // Its buffers back, it is handed sockets again: they were what kept them from it. For seconds, not a count of
            // connections: those the kernel gives it fill its room too, until its next reading.
            hold.Release(fleet.B);
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref SpareBuffersOf(fleet.B)) > 0, 5_000), "reactor 1 never read its buffers back");
            AwaitTick(fleet.A);   // and the busy one plans from that
            var watch = Stopwatch.StartNew();
            while (fleet.A.AcceptsForwarded == 0 && watch.ElapsedMilliseconds < 5_000)
            {
                using Socket client = Moves.Connect(fleet.Port);
                Assert.Equal("hello", MoveFleet.Exchange(client, "hello")[1..]);
            }
            if (fleet.A.AcceptsForwarded == 0)
            {
                BusyReactor.SkipUnlessStill(fleet.A);   // one that no longer reads busy hands nothing on, buffers or not
            }
            Assert.True(fleet.A.AcceptsForwarded > 0, "the busy reactor handed nothing on to the other with its buffers back");
        }, !TestServer.KernelAtLeast(6, 8));

        runner.Test("accept balance: a reactor that can't read its shared ring's head, as before Linux 6.8, sets no limit by its buffers", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(MoveFleet.Shared() with { RecvSlots = 64 }));
            AwaitSpare(fleet.B, 64 - 16);   // read, past the 16 that MinFreeBuffersPercent 25 keeps
            Moves.On(fleet.B, () => RingHeadReadableOf(fleet.B) = false);   // as when the kernel doesn't know the call
            AwaitSpare(fleet.B, int.MaxValue);
        }, !TestServer.KernelAtLeast(6, 8));
    }

    // Until the reactor reads that many free buffers past what it keeps, and again at its next tick: what is held has landed,
    // and nothing else comes or goes.
    private static void AwaitSpare(Reactor reactor, int spare)
    {
        int read = 0;
        Assert.True(SpinWait.SpinUntil(() => (read = Volatile.Read(ref SpareBuffersOf(reactor))) == spare, 5_000),
            $"reactor {reactor.ShardIndex} read {read} free buffers past what it keeps, not {spare}");
        AwaitTick(reactor);
        Assert.Equal(spare, Volatile.Read(ref SpareBuffersOf(reactor)));
    }

    // A handler that, on the reactor asked, holds what a connection is sent, in the buffers it came in, until let go; it
    // answers the rest as MoveFleet.Tell does.
    private sealed class BufferHold
    {
        private readonly ConcurrentQueue<TaskCompletionSource> _gates = new();
        private Reactor? _on;

        public async Task Handle(TcpConnection conn)
        {
            if (!ReferenceEquals(conn.Reactor, Volatile.Read(ref _on)))
            {
                await MoveFleet.Tell(conn);
                return;
            }

            var gate = new TaskCompletionSource();   // its own: a task's first awaiter alone continues inline, the rest on the pool
            _gates.Enqueue(gate);
            await gate.Task;
            while ((await MoveFleet.ReadText(conn)).Length > 0)
            {
                // each delivery's buffers handed back, until the peer closes
            }
        }

        // Connections on B, each sent one message: one delivery, one buffer held.
        public void Take(MoveFleet fleet, int count)
        {
            Volatile.Write(ref _on, fleet.B);
            for (int i = 0; i < count; i++)
            {
                fleet.Connect(fleet.B).Client.Send("held"u8);
            }
            // A handler decides as it starts, which can be after Connect has its connection.
            Assert.True(SpinWait.SpinUntil(() => _gates.Count == count, 5_000), $"{_gates.Count} of {count} handlers held what they were sent");
            Volatile.Write(ref _on, null);
        }

        // On the reactor, where each handler then goes on.
        public void Release(Reactor reactor) => reactor.ScheduleOnReactor(static state =>
        {
            foreach (TaskCompletionSource gate in (ConcurrentQueue<TaskCompletionSource>)state!)
            {
                gate.TrySetResult();
            }
        }, _gates);
    }

    // Balancing from the start, whatever the connections' lifetimes, unless told otherwise.
    private static AcceptBalanceOptions OpenWith(LoadReading reading)
        => new() { StartAfterMs = 0, MinLifetimeMs = 0, Reading = reading };

    private static ServerConfig On(ServerConfig? config = null, AcceptBalanceOptions? options = null)
    {
        config ??= MoveFleet.Shared();
        return config with
        {
            Tcp = config.Tcp! with { AcceptBalance = options ?? new AcceptBalanceOptions { StartAfterMs = 0, MinLifetimeMs = 0 } },
        };
    }

    // True when closed: it went to the reactor that stopped, or waited in its listen queue. False when the busy one serves
    // it: it kept it, the other having no room left. One with nobody times out.
    private static bool ClosedOrServedByA(Socket client)
    {
        try
        {
            client.Send("hello"u8);
            var buffer = new byte[6];
            int got = 0;
            while (got < buffer.Length)
            {
                int n = client.Receive(buffer, got, buffer.Length - got, SocketFlags.None);
                if (n == 0)
                {
                    return true;
                }
                got += n;
            }
            Assert.Equal("0hello", Encoding.ASCII.GetString(buffer));
            return false;
        }
        catch (SocketException e) when (e.SocketErrorCode is SocketError.ConnectionReset or SocketError.ConnectionAborted or SocketError.Shutdown)
        {
            return true;   // one still in the listener's queue when it closed
        }
    }

    // Three reactors reading how busy they are as told, with idle connections live (KeepIdle), the first kept busy, on a CPU
    // or asleep out of its loop's wait, a hold at a time: of the 60 connections, it hands on at least four for each one it
    // serves itself.
    private static void HandsOnWhatItAccepts(ServerConfig config, LoadReading reading, bool asleep, int holdMs = 5)
    {
        using var fleet = new MoveFleet(3, MoveFleet.Tell, On(RoomForIdle(config), OpenWith(reading)));
        KeepIdle(fleet);
        using var busy = new BusyReactor(fleet.A, asleep, holdMs);
        busy.AwaitReading();

        Socket[] clients = Enumerable.Range(0, 60).Select(_ => Moves.Connect(fleet.Port)).ToArray();
        var servedBy = new int[3];
        for (int i = 0; i < clients.Length; i++)
        {
            string answer = MoveFleet.Exchange(clients[i], $"hello {i:D2}");
            Assert.Equal($"hello {i:D2}", answer[1..]);
            servedBy[answer[0] - '0']++;
            clients[i].Dispose();
        }
        long forwarded = fleet.A.AcceptsForwarded;
        Assert.True(forwarded > 0 && servedBy[0] * 4 <= forwarded,
            $"the busy reactor handed {forwarded} connections on and served {servedBy[0]} itself; the others served {servedBy[1]} and {servedBy[2]}");
    }

    // So many idle connections, wherever the kernel puts them, that one costs next to nothing by the readings, and the
    // others have room for all a busy reactor hands them; with none open it would keep what it accepts, having nothing to
    // price one by. Read by every reactor at a tick once this returns.
    private static void KeepIdle(MoveFleet fleet)
    {
        fleet.ConnectIdle(IdleConnections);
        foreach (Reactor reactor in fleet.Reactors)
        {
            AwaitTick(reactor);
        }
    }

    private const int IdleConnections = 300;

    // In incremental mode, group ids for the idle connections and the test's own, wherever the kernel puts them.
    private static ServerConfig RoomForIdle(ServerConfig config)
        => config.Incremental is { } incremental ? config with { Incremental = incremental with { MaxConnections = 512 } } : config;

    private static void AwaitTick(Reactor reactor)
    {
        long lastTick = Volatile.Read(ref LastTickOf(reactor));
        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref LastTickOf(reactor)) != lastTick, 5_000), $"reactor {reactor.ShardIndex} never ticked");
    }

    // What the reactor publishes for the others, on its card: a LoadCard, which is internal to ioxide, so the reactor's
    // field is read by reflection, the card's own through accessors that name its type.
    private static readonly FieldInfo LoadCardField = typeof(Reactor).GetField("_loadCard", BindingFlags.NonPublic | BindingFlags.Instance)!;

    private static ref long LastTickOf(Reactor reactor) => ref LastTickMs(LoadCardField.GetValue(reactor)!);

    private static ref int SpareBuffersOf(Reactor reactor) => ref SpareBuffersAtLastTick(LoadCardField.GetValue(reactor)!);

    private static int PendingHandoffsOf(Reactor reactor) => Volatile.Read(ref PendingHandoffs(LoadCardField.GetValue(reactor)!));

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "LastTickMs")]
    private static extern ref long LastTickMs([UnsafeAccessorType("ioxide.LoadCard, ioxide")] object card);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "SpareBuffersAtLastTick")]
    private static extern ref int SpareBuffersAtLastTick([UnsafeAccessorType("ioxide.LoadCard, ioxide")] object card);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "PendingHandoffs")]
    private static extern ref int PendingHandoffs([UnsafeAccessorType("ioxide.LoadCard, ioxide")] object card);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_loopWaitNs")]
    private static extern ref long LoopWaitNsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeGids")]
    private static extern ref Stack<ushort>? FreeGidsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ringHeadReadable")]
    private static extern ref bool RingHeadReadableOf(Reactor reactor);
}
