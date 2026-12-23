using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// The tick checks a connection only once something on it can be due (Reactor.CheckConnections). On a reactor that never
/// runs, whose clock is set by hand.
/// </summary>
internal static class SweepCheckTests
{
    private const int QuietMs = 3_000;

    public static void Register(Runner runner)
    {
        foreach ((int readMs, int sendMs, bool balance) in new[]
        {
            (60_000, 60_000, false), (60_000, 60_000, true), (5_000, 20_000, true), (20_000, 5_000, false), (700, 700, false), (2_000, 0, false), (0, 2_000, true), (0, 0, true),
        })
        {
            runner.Test($"sweep: checked only when due, connections are closed, and counted as new and quiet, at the tick they would be if all were checked on each (read {readMs} ms, send {sendMs} ms{(balance ? ", balancing" : "")})", () =>
            {
                for (int seed = 1; seed <= 6; seed++)
                {
                    new Lives(readMs, sendMs, balance, seed).Run(ticks: 1_500);
                }
            });
        }

        runner.Test("sweep: a silent connection is checked at the first tick and when its time is up, and in between once more where balancing counts it as quiet", () =>
        {
            foreach ((bool balance, string expected) in new[] { (false, "257 60007"), (true, "257 3007 60007") })
            {
                Reactor reactor = NeverRunning(60_000, 60_000, balance);
                TcpConnection conn = Tracked(reactor, nowMs: 1_000_000);
                Assert.True(!conn.TryReadOrPark(new Reader(conn), out _), "the read did not park");
                var checkedAt = new List<long>();
                for (long ms = 257; ms < 61_000; ms += 250)
                {
                    reactor.NowMs = 1_000_000 + ms;
                    if (NextCheckMsOf(reactor)[conn.Slot] <= reactor.NowMs)
                    {
                        checkedAt.Add(ms);
                    }
                    CheckConnections(reactor, reactor.NowMs, starved: false);
                }
                Assert.Equal((balance, expected, true), (balance, string.Join(" ", checkedAt), conn.SweepClosed));
                conn.Dispose();
            }
        });

        runner.Test("sweep: a tick that comes late, behind a handler that held the reactor up for longer than both timeouts, closes no connection that was not waiting", () =>
        {
            Reactor reactor = NeverRunning(1_000, 1_000, balance: false);
            TcpConnection inHandler = Tracked(reactor, nowMs: 1_000_000), flushCalled = Tracked(reactor, 1_000_000), waiting = Tracked(reactor, 1_000_000);
            InProgressOf(flushCalled) = 1;   // off the reactor, and caught before it has armed
            Assert.True(!waiting.TryReadOrPark(new Reader(waiting), out _), "the read did not park");
            CheckConnections(reactor, 1_000_000 + 5_000, starved: false);
            Assert.Equal((false, false, true), (inHandler.SweepClosed, flushCalled.SweepClosed, waiting.SweepClosed));
            Array.ForEach([inHandler, flushCalled, waiting], conn => conn.Dispose());
        });

        runner.Test("sweep: the read clock starts again when a flush is done, however long ago that was asked for", () =>
        {
            Reactor reactor = NeverRunning(60_000, 0, balance: false);
            TcpConnection conn = Tracked(reactor, nowMs: 1_000_000);
            Assert.True(!conn.TryReadOrPark(new Reader(conn), out _), "the read did not park");
            Flush(reactor, conn);
            foreach ((long ms, bool done, bool closed) in new[] { (59_000L, false, false), (90_000L, true, false), (150_000L, false, false), (150_001L, false, true) })
            {
                reactor.NowMs = 1_000_000 + ms;
                if (done)
                {
                    FinishSend(reactor, conn);
                }
                CheckConnections(reactor, reactor.NowMs, starved: false);
                Assert.Equal((ms, closed), (ms, conn.SweepClosed));
            }
            conn.Dispose();
        });

        runner.Test("sweep: a connection whose handler ended the writing long before it returned is closed at the next tick, its client's time to close being over", () =>
        {
            Reactor reactor = NeverRunning(60_000, 60_000, balance: true);
            TcpConnection conn = Tracked(reactor, nowMs: 1_000_000);
            conn.ShutdownWrite();
            foreach ((long ms, bool returns, bool closed) in new[] { (30_000L, false, false), (59_000L, false, false), (70_000L, false, false), (70_250L, true, true) })
            {
                reactor.NowMs = 1_000_000 + ms;
                if (returns)
                {
                    conn.ReleaseHandlerRef();
                }
                else
                {
                    conn.ReadParkedMs = reactor.NowMs;   // it reads on
                }
                CheckConnections(reactor, reactor.NowMs, starved: false);
                Assert.Equal((ms, closed), (ms, conn.SweepClosed));
            }
            conn.Dispose();
        });

        runner.Test("sweep: while a recv waits for a buffer every connection is checked, due or not, but for one it has closed", () =>
        {
            Reactor reactor = NeverRunning(60_000, 60_000, balance: false);
            TcpConnection[] conns = [.. Enumerable.Range(0, 100).Select(_ => Tracked(reactor, nowMs: 1_000_000))];
            CheckConnections(reactor, 1_000_000, starved: false);
            reactor.NowMs = 1_001_000;   // a second on, when none is due
            foreach ((bool starved, long next) in new[] { (false, 1_060_000L), (true, 1_061_000L) })
            {
                CheckConnections(reactor, reactor.NowMs, starved);
                Assert.True(NextCheckMsOf(reactor).Take(conns.Length).All(ms => ms == next), $"with a recv waiting {starved}: next at {string.Join(" ", NextCheckMsOf(reactor).Take(conns.Length).Distinct())}, not {next}");
            }

            Assert.True(!conns[0].TryReadOrPark(new Reader(conns[0]), out _), "the read did not park");
            CheckConnections(reactor, reactor.NowMs + 60_001, starved: true);
            CheckConnections(reactor, reactor.NowMs + 60_002, starved: true);
            Assert.Equal((true, long.MaxValue), (conns[0].SweepClosed, NextCheckMsOf(reactor)[conns[0].Slot]));
            Array.ForEach(conns, conn => conn.Dispose());
        });
    }

    // Connections that read, send, half-close, end and give their slot to others, at random but for the seed.
    private sealed class Lives(int readMs, int sendMs, bool balance, int seed)
    {
        private const int Count = 150;

        private readonly Reactor _reactor = NeverRunning(readMs, sendMs, balance);
        private readonly Random _random = new(seed);
        private readonly TcpConnection?[] _conns = new TcpConnection?[Count];
        private readonly long[] _handedOverMs = new long[Count], _usedMs = new long[Count];
        private readonly bool[] _quiet = new bool[Count];

        public void Run(int ticks)
        {
            _reactor.NowMs = 1_000_000;
            long closed = 0, due = 0, all = 0;
            for (int tick = 0; tick < ticks; tick++)
            {
                for (int pass = 0; pass < 4; pass++)
                {
                    _reactor.NowMs += _random.Next(1, 100);
                    for (int left = _random.Next(6); left > 0; left--)
                    {
                        Act(_random.Next(1 + _random.Next(Count)));   // the lower its number, the busier it is
                    }
                }

                RunDeferredWriteShutdowns(_reactor);
                long now = _reactor.NowMs + (_random.Next(100) == 0 ? _random.Next(90_000) : _random.Next(3));   // now and then a pass is a long one
                bool[] over = [.. _conns.Select(conn => conn is not null && (conn.SweepClosed || TimeIsUp(conn, now)))];
                due += NextCheckMsOf(_reactor).Take(SlotsUsedOf(_reactor)).Count(ms => ms <= now);
                all += SlotsUsedOf(_reactor);
                CheckConnections(_reactor, now, starved: false);
                Assert.True(FreeSlotsOf(_reactor).All(slot => NextCheckMsOf(_reactor)[slot] > now), $"seed {seed}, tick {tick}: a slot with no connection is due again");

                for (int i = 0; i < Count; i++)
                {
                    Assert.True((_conns[i]?.SweepClosed ?? false) == over[i], $"seed {seed}, tick {tick}: connection {i} is {(over[i] ? "left" : "closed")}, {Describe(i, now)}");
                    closed += over[i] ? 1 : 0;
                }
                if (balance)
                {
                    AssertCounted(tick, now);
                }
                _reactor.NowMs = now;
            }

            Assert.True(readMs + sendMs == 0 || closed > 0, $"seed {seed}: none was closed, so this proved little");
            Assert.True(due * (readMs + sendMs is > 0 and < 10_000 ? 1.5 : 4) < all, $"seed {seed}: {due} of {all} were due");
            Array.ForEach(_conns, conn => conn?.Dispose());
        }

        // As main's sweep judged each connection on every tick.
        private bool TimeIsUp(TcpConnection conn, long now)
            => conn.FlushOutstanding
                ? sendMs > 0 && conn.FlushArmed && now - conn.FlushArmedMs > sendMs
                : readMs > 0 && conn.WaitingOnPeer(out long sinceMs) && now - sinceMs > readMs;

        private void AssertCounted(int tick, long now)
        {
            int lately = 0, quiet = 0, quietHandedOver = 0;
            for (int i = 0; i < Count; i++)
            {
                if (_conns[i] is not { } conn)
                {
                    continue;
                }
                bool isNew = !conn.IsClosed && _handedOverMs[i] != 0 && now - _handedOverMs[i] < QuietMs;
                _quiet[i] = !conn.IsClosed && (_quiet[i] || !isNew && !conn.FlushArmed && now - _usedMs[i] >= QuietMs);
                Assert.True((conn.HandedOverMs > 0, conn.CountedQuiet) == (isNew, _quiet[i]),
                    $"seed {seed}, tick {tick}: connection {i} counts as new {conn.HandedOverMs > 0}, not {isNew}, and as quiet {conn.CountedQuiet}, not {_quiet[i]}, {Describe(i, now)}");
                lately += conn.HandedOverMs > 0 ? 1 : 0;
                quiet += conn.CountedQuiet ? 1 : 0;
                quietHandedOver += conn.CountedQuiet && _handedOverMs[i] != 0 ? 1 : 0;
            }
            Assert.Equal((seed, tick, lately, quiet, quietHandedOver), (seed, tick, HandedLatelyOf(_reactor), QuietOf(_reactor), QuietHandedOverOf(_reactor)));
        }

        private string Describe(int i, long now)
            => _conns[i] is not { } conn ? "gone" : $"now {now}, read since {conn.ReadParkedMs} (waits {conn.ReadParked}), flush asked for at {conn.FlushArmedMs} (out {conn.FlushOutstanding}, armed {conn.FlushArmed}), last done at {conn.FlushDoneMs}, write side ended at {conn.WriteShutdownMs}, over for its handler {conn.IsClosed}";

        private void Act(int i)
        {
            if (_conns[i] is not { } conn)
            {
                Start(i);
                return;
            }
            if (conn.SweepClosed || _random.Next(12) == 0)
            {
                Untrack(_reactor, conn);   // its recv has ended
                conn.MarkClosed();
                FreeSlotsOf(_reactor).Push(conn.Slot);
                conn.Dispose();
                _conns[i] = null;
                return;
            }
            switch (_random.Next(10))
            {
                case 0 when !conn.HandlerReleased:
                    conn.ReleaseHandlerRef();
                    break;
                case 1 when !conn.IsClosed:
                    conn.ShutdownWrite();
                    break;
                case 2 or 3 when conn.ReadParked:
                    OnTcpRecvCompletionShared(_reactor, conn.Slot, (ushort)conn.Generation, res: 1, Native.IORING_CQE_F_MORE);
                    _quiet[i] = false;
                    if (balance || _random.Next(2) == 0)   // else its handler works on it first, for which the count has no time of its own
                    {
                        Read(i, conn);
                    }
                    break;
                case 4 or 5 when !conn.IsClosed && !conn.ReadParked:
                    Read(i, conn);
                    break;
                case 6 when !conn.IsClosed && !conn.FlushOutstanding && !conn.WriteSideEnded:
                    Flush(_reactor, conn);
                    _quiet[i] = false;
                    break;
                case 7 when !conn.FlushOutstanding:
                    InProgressOf(conn) = 1;   // a flush call off the reactor, before it has armed
                    break;
                case 8 or 9 when conn.FlushSubmitted:
                    FinishSend(_reactor, conn);
                    _usedMs[i] = _reactor.NowMs;
                    break;
                case 8 or 9 when conn.FlushOutstanding:
                    InProgressOf(conn) = 0;
                    break;
            }
        }

        private void Start(int i)
        {
            bool handedOver = balance && _random.Next(2) == 0;
            TcpConnection conn = _conns[i] = Tracked(_reactor, _reactor.NowMs);
            _handedOverMs[i] = conn.HandedOverMs = handedOver ? _reactor.NowMs : 0;
            HandedLatelyOf(_reactor) += handedOver ? 1 : 0;
            (_quiet[i], _usedMs[i]) = (false, 0);
            if (_random.Next(4) != 0)
            {
                Read(i, conn);
            }
        }

        private void Read(int i, TcpConnection conn)
        {
            Assert.True(!conn.TryReadOrPark(new Reader(conn), out _), "the read did not park");
            _usedMs[i] = _reactor.NowMs;
        }
    }

    // Takes what a read brings.
    private sealed class Reader(TcpConnection conn) : IRecvListener
    {
        public void OnParking()
        {
        }

        public void OnRecvReady(RecvSnapshot snapshot)
        {
            while (conn.TryGetItem(snapshot, out _))
            {
            }
        }
    }

    private static Reactor NeverRunning(int readMs, int sendMs, bool balance)
    {
        var reactor = new Reactor(0, new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { ReadTimeoutMs = readMs, SendTimeoutMs = sendMs, AcceptBalance = balance } });
        JoinAcceptFleet(reactor);
        return reactor;
    }

    // fd -1: nothing here touches a socket.
    private static TcpConnection Tracked(Reactor reactor, long nowMs)
    {
        reactor.NowMs = nowMs;
        var conn = new TcpConnection(reactor, -1, 64, 8);
        conn.InitRefs();
        Track(reactor, conn);
        return conn;
    }

    // Handed to the kernel, which there is none of: FinishSend ends it.
    private static void Flush(Reactor reactor, TcpConnection conn)
    {
        conn.Write("x"u8);
        _ = conn.FlushAsync();
        Assert.True(conn.TryClaimFlush(), "the flush did not arm");
        DrainFlushQ(reactor);
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "CheckConnections")]
    private static extern void CheckConnections(Reactor reactor, long now, bool starved);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_nextCheckMs")]
    private static extern ref long[] NextCheckMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slotsUsed")]
    private static extern ref int SlotsUsedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeSlots")]
    private static extern ref Stack<int> FreeSlotsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handedLately")]
    private static extern ref int HandedLatelyOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_quiet")]
    private static extern ref int QuietOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_quietHandedOver")]
    private static extern ref int QuietHandedOverOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushInProgress")]
    private static extern ref int InProgressOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "JoinAcceptFleet")]
    private static extern void JoinAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Track")]
    private static extern void Track(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Untrack")]
    private static extern void Untrack(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "FinishSend")]
    private static extern void FinishSend(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainFlushQ")]
    private static extern void DrainFlushQ(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "RunDeferredWriteShutdowns")]
    private static extern void RunDeferredWriteShutdowns(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnTcpRecvCompletionShared")]
    private static extern void OnTcpRecvCompletionShared(Reactor reactor, int slot, ushort gen, int res, uint flags);
}
