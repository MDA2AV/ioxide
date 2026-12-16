using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Which reactor a busy one hands a socket it accepts to (<see cref="TcpOptions.AcceptBalance"/>), on readings put there
/// by hand: the reactors never run. Each reactor plans at its tick (PlanForwards) and draws at each accept.
/// </summary>
internal static class AcceptBalanceTests
{
    // Every test sets what it tests; the rest is out of the way.
    private static readonly AcceptBalanceOptions Open = new() { StartAfterMs = 0, MinLifetimeMs = 0 };

    public static void Register(Runner runner)
    {
        runner.Test("accept balance: off by default, and for a reactor alone, or numbered out of its fleet", () =>
        {
            Assert.True(new TcpOptions().AcceptBalance is null, "on by default");
            foreach ((ServerConfig config, int id) in new[]
            {
                (new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions() }, 0),
                (new ServerConfig { ReactorCount = 1, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } }, 0),
                (new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } }, 2),
            })
            {
                var reactor = new Reactor(id, config);
                JoinAcceptFleet(reactor);
                Assert.True(AcceptFleetOf(reactor).Length == 0, "it joined a fleet");
            }
        });

        runner.Test("accept balance: a setting out of range is refused when the reactor is made", () =>
        {
            foreach (AcceptBalanceOptions bad in new[]
            {
                Open with { StartAfterMs = -1 }, Open with { MinLifetimeMs = -1 }, Open with { BusyFromPercent = 101 },
                Open with { UnderMeanPercent = -1 }, Open with { LighterByPercent = 101 }, Open with { FillPercent = -1 },
                Open with { MinFreeBuffersPercent = -1 }, Open with { MinFreeBuffersPercent = 101 },
            })
            {
                var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = bad } };
                Assert.Throws<ArgumentOutOfRangeException>(() => new Reactor(0, config));
            }
        });

        runner.Test("accept balance: a reactor hands nothing on before it has run StartAfterMs", () =>
        {
            // It joined after the fleet's now and before joined, on the same clock: its start is somewhere in between.
            Reactor[] fleet = Fleet(Open with { StartAfterMs = 10_000 }, [100, 0], keepStart: true);
            long joined = Native.MonotonicMs;
            PlanForwards(fleet[0], fleet[0].NowMs + 10_000 - 1);
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket on before it had run StartAfterMs");
            PlanForwards(fleet[0], joined + 10_000);
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "it kept its sockets past StartAfterMs");
        });

        runner.Test("accept balance: a reactor under BusyFromPercent, or under the mean, keeps what it accepts", () =>
        {
            foreach ((int busyFrom, int[] loads, bool gives) in new (int, int[], bool)[]
            {
                (50, [49, 0], false),
                (50, [50, 0], true),
                (30, [40, 0], true),
                (50, [55, 90, 90, 0], false),   // the mean is 58
                (50, [60, 90, 90, 0], true),    // the mean is 60
            })
            {
                Reactor[] fleet = Fleet(Open with { BusyFromPercent = busyFrom }, loads);
                Assert.True(GivingOf(fleet[0]) == gives,
                    $"at [{string.Join(", ", loads)}] with BusyFromPercent {busyFrom} it {(gives ? "kept" : "handed on")} what it accepts");
            }
        });

        runner.Test("accept balance: only a reactor UnderMeanPercent under the mean takes, and only LighterByPercent under the giver", () =>
        {
            foreach ((int underMean, int lighterBy, int[] loads, int? to) in new (int, int, int[], int?)[]
            {
                (5, 10, [100, 70, 20, 90], 2),   // the mean is 70: the one at 70 is not under it
                (5, 10, [80, 80, 76, 84], null), // the mean is 80: 76 is 4 under
                (5, 10, [100, 88, 84, 88], 2),   // the mean is 90: the two at 88 are 12 under the giver, but 2 under the mean
                (5, 10, [80, 75, 85, 80], null), // 75 is under the mean, but only 5 under the giver
                (5, 5, [80, 75, 85, 80], 1),
                (0, 10, [80, 70, 90], 1),        // the mean is 80
            })
            {
                Reactor[] fleet = Fleet(Open with { UnderMeanPercent = underMean, LighterByPercent = lighterBy }, loads);
                for (int i = 0; i < 20; i++)
                {
                    Reactor? picked = GivingOf(fleet[0]) ? DrawTaker(fleet[0]) : null;
                    Assert.True(to is { } taker ? ReferenceEquals(picked, fleet[taker]) : picked is null,
                        $"at [{string.Join(", ", loads)}] it picked {picked?.ShardIndex.ToString() ?? "nobody"}, not {to?.ToString() ?? "nobody"}");
                }
            }
        });

        runner.Test("accept balance: the reactors that may take are drawn in proportion to how far under the mean they read", () =>
        {
            Reactor[] fleet = Fleet(Open, [100, 40, 10, 50]);   // the mean is 50: 10 and 40 under it
            var picked = new int[4];
            for (int i = 0; i < 5_000; i++)
            {
                picked[DrawTaker(fleet[0])!.ShardIndex]++;
            }
            Assert.True(picked[0] == 0 && picked[3] == 0 && picked[1] is > 800 and < 1_200 && picked[2] is > 3_800 and < 4_200,
                $"of 5,000: {picked[1]} to the one 10 under, {picked[2]} to the one 40 under, {picked[3]} to the one at the mean");
        });

        runner.Test("accept balance: a reactor is passed over once what it took since its reading fills FillPercent of its way to the mean", () =>
        {
            // 20 connections between them read 100 points: 5 a connection. The idle one is 50 under the mean.
            foreach ((int fill, int room) in new[] { (50, 5), (100, 10) })
            {
                Reactor[] fleet = Fleet(Open with { FillPercent = fill }, [100, 0], live: [10, 10]);
                for (int took = 0; took <= room; took++)
                {
                    StartedOf(fleet[1]) = took;
                    Reactor? picked = DrawTaker(fleet[0]);
                    Assert.True(took < room ? ReferenceEquals(picked, fleet[1]) : picked is null,
                        $"with FillPercent {fill}, having taken {took}, it was {(picked is null ? "passed over" : "picked")}");
                }
            }
        });

        runner.Test("accept balance: while the server's connections live shorter than MinLifetimeMs every reactor keeps what it accepts", () =>
        {
            // 80 connections between them. The busy one's own last long (it hands the short ones on, and they end on the
            // other): 6 ending a tick there make them live 80 / 6 ticks, 3.3 s; 4 a tick, 5 s.
            foreach ((int minLifetime, int endedPerTick, bool gives) in new[] { (4_000, 6, false), (4_000, 4, true), (0, 80, true) })
            {
                Reactor[] fleet = Fleet(Open with { MinLifetimeMs = minLifetime }, [100, 0], live: [40, 40]);
                EndedPerTickOf(fleet[1]) = endedPerTick * 256;
                PlanForwards(fleet[0], fleet[0].NowMs);
                Assert.True(GivingOf(fleet[0]) == gives,
                    $"with {endedPerTick} of 80 connections ending a tick and MinLifetimeMs {minLifetime} it {(gives ? "kept" : "handed on")} what it accepts");
            }
        });

        runner.Test("accept balance: a reactor that is stopping, stuck, or out of group ids is neither drawn nor in the mean", () =>
        {
            // At 0%, and in the mean, it would make it 46 and the one at 50 no taker; drawn, it would take every draw.
            Reactor[] fleet = Fleet(Open, [90, 0, 50]);
            CpuReadAtOf(fleet[1]) = fleet[0].NowMs - (2 * Reactor.TickMs) - 1;
            PlanForwards(fleet[0], fleet[0].NowMs);
            for (int i = 0; i < 20; i++)
            {
                Assert.True(ReferenceEquals(DrawTaker(fleet[0]), fleet[2]), "the one at 50 was not drawn beside a stuck one");
            }

            fleet = Fleet(Open, [90, 0, 50]);
            StopRequestedOf(fleet[1]) = true;
            PlanForwards(fleet[0], fleet[0].NowMs);
            Assert.True(ReferenceEquals(DrawTaker(fleet[0]), fleet[2]), "the one at 50 was not drawn beside a stopping one");

            var config = new ServerConfig
            {
                ReactorCount = 3, Udp = null, Incremental = new IncrementalOptions(), Tcp = new TcpOptions { AcceptBalance = Open },
            };
            fleet = Fleet(config, [90, 0, 50]);
            GidsLeftOf(fleet[1]) = 0;
            PlanForwards(fleet[0], fleet[0].NowMs);
            for (int i = 0; i < 20; i++)
            {
                Assert.True(ReferenceEquals(DrawTaker(fleet[0]), fleet[2]), "the one at 50 was not drawn beside a full one");
            }
        });

        runner.Test("accept balance: in incremental mode a reactor takes no more sockets than it had group ids left at its reading", () =>
        {
            var config = new ServerConfig
            {
                ReactorCount = 2, Udp = null, Incremental = new IncrementalOptions(), Tcp = new TcpOptions { AcceptBalance = Open },
            };
            Reactor[] fleet = Fleet(config, [100, 0], live: [0, 0]);   // no cost known: only the group ids limit it
            GidsLeftOf(fleet[1]) = 2;
            for (int took = 0; took <= 2; took++)
            {
                StartedOf(fleet[1]) = took;
                Reactor? picked = DrawTaker(fleet[0]);
                Assert.True(took < 2 ? ReferenceEquals(picked, fleet[1]) : picked is null,
                    $"with 2 group ids left at its reading and {took} taken since, it was {(picked is null ? "passed over" : "drawn")}");
            }
        });

        runner.Test("accept balance: on the shared ring a reactor with no free buffers past MinFreeBuffersPercent is neither drawn nor in the mean", () =>
        {
            // As a full one in incremental mode: at 0%, and in the mean, it would make it 46 and the one at 50 no taker.
            foreach (int spare in new[] { 0, -1 })
            {
                Reactor[] fleet = Fleet(Open, [90, 0, 50]);
                SpareBuffersOf(fleet[1]) = spare;
                PlanForwards(fleet[0], fleet[0].NowMs);
                for (int i = 0; i < 20; i++)
                {
                    Assert.True(ReferenceEquals(DrawTaker(fleet[0]), fleet[2]),
                        $"the one at 50 was not drawn beside one with {spare} free buffers past MinFreeBuffersPercent");
                }
            }
        });

        runner.Test("accept balance: on the shared ring a reactor takes no more sockets than it had free buffers past MinFreeBuffersPercent at its reading", () =>
        {
            Reactor[] fleet = Fleet(Open, [100, 0], live: [0, 0]);   // no cost known: only the buffers limit it
            Assert.True(SpareBuffersOf(fleet[1]) == int.MaxValue,
                $"a reactor that never ran, with no ring to count, joined with a limit of {SpareBuffersOf(fleet[1])} sockets");
            SpareBuffersOf(fleet[1]) = 2;
            for (int took = 0; took <= 2; took++)
            {
                StartedOf(fleet[1]) = took;
                Reactor? picked = DrawTaker(fleet[0]);
                Assert.True(took < 2 ? ReferenceEquals(picked, fleet[1]) : picked is null,
                    $"with 2 free buffers past its reserve at its reading and {took} taken since, it was {(picked is null ? "passed over" : "drawn")}");
            }
        });

        runner.Test("accept balance: a reactor's spare buffers are its shared ring's tail less the kernel's head, past MinFreeBuffersPercent, across the 16-bit wrap", () =>
        {
            foreach ((ushort tail, ushort head, uint entries, int percent, int spare) in new (ushort, ushort, uint, int, int)[]
            {
                (28, 65_500, 64, 0, 64),   // the tail wrapped past 65,535 and the head not yet: all 64 free
                (10, 65_530, 64, 25, 0),   // wrapped too: 16 free, all of them kept
                (32, 25, 32, 25, -1),      // 25 of 32 taken: 7 free, one short of the 8 kept
            })
            {
                int got = SpareBuffers(null, tail, head, entries, percent);
                Assert.True(got == spare, $"tail {tail}, head {head} of {entries} keeping {percent}%: {got} spare, not {spare}");
            }
        });

        runner.Test("accept balance: connections that ended since a reactor's reading make no room before its next one", () =>
        {
            // Room for 5 at 5 points a connection. It took 5 and lost 5 since: a wave of connections reconnecting together.
            Reactor[] fleet = Fleet(Open, [100, 0], live: [10, 10]);
            StartedOf(fleet[1]) = 5;
            Assert.True(DrawTaker(fleet[0]) is null, "five that left made room for more");
        });

        runner.Test("accept balance: sockets on their way to a reactor count as taken", () =>
        {
            // As in the FillPercent test: room for 5 at 5 points a connection. None started there yet.
            Reactor[] fleet = Fleet(Open, [100, 0], live: [10, 10]);
            for (int i = 0; i < 5; i++)
            {
                Assert.True(ForwardAccept(fleet[0], -1, 8080), $"the socket {i + 1} was kept");
            }
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "a sixth went to a reactor with five on their way and room for five");
            Assert.Equal(5, InboundOf(fleet[1]));
        });

        runner.Test("accept balance: a reactor counts the connections that end between its readings", () =>
        {
            Reactor[] fleet = Fleet(Open, [0, 0]);
            Reactor reactor = fleet[0];
            StartedOf(reactor) += 10;   // 10 started since its last reading, and it has 4 more than then: 6 ended
            SlotsUsedOf(reactor) += 4;
            ReadLoad(reactor);
            Assert.Equal(6 * 256 / 4, EndedPerTickOf(reactor));
            ReadLoad(reactor);   // none since
            Assert.Equal(6 * 256 / 4 * 3 / 4, EndedPerTickOf(reactor));
        });

        runner.Test("accept balance: nothing goes between reactors that are evenly busy", () =>
        {
            foreach (int[] loads in new[] { new[] { 80, 80, 80, 80 }, [100, 95, 91, 100], [60, 55, 51, 59] })
            {
                Reactor[] fleet = Fleet(Open, loads);
                foreach (Reactor from in fleet)
                {
                    PlanForwards(from, from.NowMs);
                    Assert.True(!GivingOf(from) || DrawTaker(from) is null, $"at [{string.Join(", ", loads)}] reactor {from.ShardIndex} handed a socket on");
                }
            }
        });

        runner.Test("accept balance: never to a reactor that is stopping, or whose tick is overdue, or that has left", () =>
        {
            Reactor[] fleet = Fleet(Open, [100, 0, 0, 0]);
            StopRequestedOf(fleet[1]) = true;
            CpuReadAtOf(fleet[2]) = fleet[0].NowMs - (2 * Reactor.TickMs) - 1;   // stuck since
            LeaveAcceptFleet(fleet[3]);
            for (int i = 0; i < 50; i++)
            {
                Assert.True(DrawTaker(fleet[0]) is null, "a socket went to one that stops, is stuck, or has left");
            }

            CpuReadAtOf(fleet[2]) = fleet[0].NowMs - Reactor.TickMs;   // a tick late is no more than a busy pass
            Assert.True(SpinWait.SpinUntil(() => ReferenceEquals(DrawTaker(fleet[0]), fleet[2]), 1_000), "it was taken for stuck");
        });

        runner.Test("accept balance: a reactor reads the share of its last tick its thread was on a CPU", () =>
        {
            var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } };
            var reactor = new Reactor(0, config);
            JoinAcceptFleet(reactor);
            long joinedAt = CpuReadAtOf(reactor);
            long until = Native.ThreadCpuNs + 100_000_000;
            while (Native.ThreadCpuNs < until)
            {
                Thread.SpinWait(100);   // on a CPU for 100 ms, however long that takes on a busy machine
            }
            ReadLoad(reactor);
            int spun = CpuPercentOf(reactor);
            long spunAt = CpuReadAtOf(reactor);
            Thread.Sleep(200);
            ReadLoad(reactor);
            int slept = CpuPercentOf(reactor);
            // At least 100 ms on a CPU over the time the spin took on the reading's clock: all of a CPU on an idle machine,
            // whatever share it was given on a busy one.
            long spunMs = Math.Max(1, spunAt - joinedAt);
            Assert.True(spun >= 10_000 / spunMs && slept < 10,
                $"{spun}% for {spunMs} ms of which it spun 100, and {slept}% for a tick spent asleep");
            Assert.True(CpuReadAtOf(reactor) >= spunAt + 150, "the reading's time stood still");   // a coarse clock: 200 ms can read as 190
        });

        runner.Test("accept balance: a fleet is the reactors of one config; one that leaves it leaves the one restarted in its place", () =>
        {
            var tcp = new TcpOptions { AcceptBalance = Open };
            var one = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = tcp };
            Reactor a = new(0, one), b = new(1, one), other = new(0, one with { });
            JoinAcceptFleet(a);
            JoinAcceptFleet(b);
            JoinAcceptFleet(other);
            Assert.True(ReferenceEquals(AcceptFleetOf(a), AcceptFleetOf(b)) && !ReferenceEquals(AcceptFleetOf(a), AcceptFleetOf(other)),
                "the fleets are not the configs'");

            var restarted = new Reactor(0, one);
            JoinAcceptFleet(restarted);
            LeaveAcceptFleet(a);
            Assert.True(ReferenceEquals(AcceptFleetOf(b)[0], restarted), "the reactor restarted in its place left with it");
            LeaveAcceptFleet(restarted);
            Assert.True(AcceptFleetOf(b)[0] is null, "it did not leave");
        });

        runner.Test("accept balance: in incremental mode a socket goes only to a reactor with a group id left", () =>
        {
            var config = new ServerConfig
            {
                ReactorCount = 2, Udp = null, Incremental = new IncrementalOptions(), Tcp = new TcpOptions { AcceptBalance = Open },
            };
            Reactor[] fleet = Fleet(config, [100, 0]);
            GidsLeftOf(fleet[1]) = 1;
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "it kept a socket the other had room for");
            GidsLeftOf(fleet[1]) = 0;
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to one with no room for it");
            Assert.True(fleet[0].AcceptsForwarded == 1, "a socket it kept was counted as handed on");
        });

        runner.Test("accept balance: in incremental mode a reactor counts its group ids from the start, not from its first tick", () =>
        {
            var config = new ServerConfig
            {
                ReactorCount = 2, Udp = null, Incremental = new IncrementalOptions { MaxConnections = 32 },
                Tcp = new TcpOptions { AcceptBalance = Open },
            };
            var reactor = new Reactor(1, config);
            InitIncremental(reactor);   // before the loop, then the fleet: as the reactor runs them
            JoinAcceptFleet(reactor);
            Assert.Equal(32, GidsLeftOf(reactor));
        });

        // Told it isn't stopping, the busy one posts the socket after its teardown has drained the queue for the last time.
        runner.Test("accept balance: a socket handed to a reactor whose teardown is over by the time it is posted is closed", () =>
        {
            Reactor[] fleet = Fleet(Open, [100, 0]);
            PostsClosedOf(fleet[1]) = true;
            int fd = Native.eventfd(0, 0);   // as good as a socket here
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            Assert.True(new FileInfo($"/proc/self/fd/{fd}").LinkTarget is null, "it was left open");
        });
    }

    // Reactors of one config, joined, that read these loads just now with these connections, each planned from them. Past
    // StartAfterMs unless keepStart.
    private static Reactor[] Fleet(AcceptBalanceOptions options, int[] loads, int[]? live = null, bool keepStart = false)
        => Fleet(new ServerConfig { ReactorCount = loads.Length, Udp = null, Tcp = new TcpOptions { AcceptBalance = options } },
            loads, live, keepStart);

    private static Reactor[] Fleet(ServerConfig config, int[] loads, int[]? live = null, bool keepStart = false)
    {
        Reactor[] fleet = loads.Select((_, i) => new Reactor(i, config)).ToArray();
        long now = Native.MonotonicMs;
        for (int i = 0; i < loads.Length; i++)
        {
            JoinAcceptFleet(fleet[i]);
            CpuPercentOf(fleet[i]) = loads[i];
            CpuReadAtOf(fleet[i]) = now;
            LiveAtReadOf(fleet[i]) = SlotsUsedOf(fleet[i]) = live?[i] ?? 10;
            GidsLeftOf(fleet[i]) = 1;   // its spare buffers are no limit, as it joined with no ring
            if (!keepStart)
            {
                BalanceFromOf(fleet[i]) = 0;
            }
            fleet[i].NowMs = now;
        }
        foreach (Reactor reactor in fleet)
        {
            PlanForwards(reactor, now);
        }
        return fleet;
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "JoinAcceptFleet")]
    private static extern void JoinAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "InitIncremental")]
    private static extern void InitIncremental(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "LeaveAcceptFleet")]
    private static extern void LeaveAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ReadLoad")]
    private static extern void ReadLoad(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "PlanForwards")]
    private static extern void PlanForwards(Reactor reactor, long nowMs);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrawTaker")]
    private static extern Reactor? DrawTaker(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ForwardAccept")]
    private static extern bool ForwardAccept(Reactor reactor, int fd, ushort port);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_acceptFleet")]
    private static extern ref Reactor?[] AcceptFleetOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_cpuPercent")]
    private static extern ref int CpuPercentOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_cpuReadAtMs")]
    private static extern ref long CpuReadAtOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_liveAtRead")]
    private static extern ref int LiveAtReadOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slotsUsed")]
    private static extern ref int SlotsUsedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_started")]
    private static extern ref int StartedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_endedPerTick256")]
    private static extern ref int EndedPerTickOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_balanceFromMs")]
    private static extern ref long BalanceFromOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_giving")]
    private static extern ref bool GivingOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_stopRequested")]
    private static extern ref bool StopRequestedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_postsClosed")]
    private static extern ref bool PostsClosedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_gidsLeftAtRead")]
    private static extern ref int GidsLeftOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_spareBuffersAtRead")]
    private static extern ref int SpareBuffersOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.StaticMethod, Name = "SpareBuffers")]
    private static extern int SpareBuffers(Reactor? type, ushort tail, ushort head, uint entries, int minFreePercent);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_inbound")]
    private static extern ref int InboundOf(Reactor reactor);
}
