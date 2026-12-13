using System.Diagnostics;
using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Who gives connections to whom, and which ones (<see cref="TcpOptions.Rebalance"/>), on readings and weights put there by
/// hand: the reactors never run, and their tickers are called at the ticks a test names.
/// </summary>
internal static class RebalanceTests
{
    // A look, as a tick by the clock (NowMs / TickMs): a whole number of the fleet's interval of 2 s (8 ticks).
    private const long Look = 1_000_000;

    public static void Register(Runner runner)
    {
        RegisterPairing(runner);
        RegisterSchedule(runner);
        RegisterGiving(runner);
        RegisterReading(runner);
        RegisterFleet(runner);
    }

    private static void RegisterPairing(Runner runner)
    {
        runner.Test("rebalance: one 10 points over the fleet's average gives to ones under it, the idlest first, each filled at most up to the average", () =>
        {
            Reactor[] fleet = Fleet(94, 20, 30, 20, 36);   // an average of 40
            TickAt(fleet[1], Look + 1);
            Reactor.Assignment? assignment = AssignmentOf(fleet[0]);
            Assert.True(assignment is { Count: 2 } && ReferenceEquals(assignment.Takers[0], fleet[1]) && ReferenceEquals(assignment.Takers[1], fleet[3]),
                "94 does not give to the two at 20");
            Assert.Equal(200L, assignment!.Budget[0]);   // half of 54 points: 20, up to the average, and the 7 left
            Assert.Equal(70L, assignment.Budget[1]);
            Assert.Equal(0.027, assignment.PickPerWeight);   // the 270 to go, over its squared weights' 10,000
            Assert.True(GiverOf(fleet[2]) is null && GiverOf(fleet[4]) is null, "30 or 36 was given to, with nothing left to give");
        });

        runner.Test("rebalance: at any load, of two the one 20 points over the other gives to it, and two closer stay as they are", () =>
        {
            foreach ((int own, int other, bool paired) in new[] { (30, 10, true), (29, 11, false), (60, 40, true), (59, 41, false), (90, 70, true), (89, 71, false) })
            {
                Reactor[] fleet = Fleet(own, other);
                TickAt(fleet[1], Look + 1);
                Assert.True((AssignmentOf(fleet[0]) is not null) == paired, $"{own} next to {other}: paired {!paired}");
            }
        });

        runner.Test("rebalance: a taker goes by the busier of its two ticks, so one quiet for a moment between bursts is given nothing", () =>
        {
            Reactor[] fleet = Fleet(90, 10);
            PeakOf(fleet[1]) = 60;   // busy in the first of the two ticks
            TickAt(fleet[1], Look + 1);
            Assert.True(AssignmentOf(fleet[0]) is null, "one that was busy a tick before was given connections");

            fleet = Fleet(90, 10);
            PeakOf(fleet[1]) = 40;
            TickAt(fleet[1], Look + 1);
            Assert.True(AssignmentOf(fleet[0]) is { Count: 1 } assignment && ReferenceEquals(assignment.Takers[0], fleet[1]),
                "one quiet in both ticks was not given connections");
            Assert.Equal(100L, AssignmentOf(fleet[0])!.Budget[0]);   // filled up to the average of 50 by the busier of its two
        });

        runner.Test("rebalance: the busiest gives first, and each giver to takers no other was given", () =>
        {
            Reactor[] fleet = Fleet(90, 80, 0, 0, 30);   // an average of 40
            TickAt(fleet[4], Look + 1);
            Assert.True(AssignmentOf(fleet[0]) is { Count: 1 } first && ReferenceEquals(first.Takers[0], fleet[2]) && first.Budget[0] == 250,
                "90 does not give the first idle one 25 points");
            Assert.True(AssignmentOf(fleet[1]) is { Count: 1 } second && ReferenceEquals(second.Takers[0], fleet[3]) && second.Budget[0] == 200,
                "80 does not give the second idle one 20 points");
            Assert.True(GiverOf(fleet[4]) is null, "30 was given to, with every giver done");
        });

        runner.Test("rebalance: a giver deals to eight takers at the most", () =>
        {
            Reactor[] fleet = Fleet([90, .. Enumerable.Repeat(0, 10)]);   // an average of 8
            GainOf(fleet[0]) = 1;   // 82 points to shed, 8 to each
            TickAt(fleet[1], Look + 1);
            Assert.Equal(8, AssignmentOf(fleet[0])!.Count);
            Assert.True(GiverOf(fleet[9]) is null && GiverOf(fleet[10]) is null, "a ninth taker was given to");
        });

        runner.Test("rebalance: a saturated giver sheds all of its distance from the average, filling its takers up to where they would give", () =>
        {
            Reactor[] fleet = Fleet([100, 100, .. Enumerable.Repeat(11, 62)]);   // an average of 13, given from 23
            TickAt(fleet[2], Look + 1);
            Assert.True(AssignmentOf(fleet[0]) is { Count: 8 } a && a.Budget[0] == 120 && a.Budget[7] == 30 && AssignmentOf(fleet[1]) is { Count: 8 },
                "a saturated one does not give its 87 points, 12 to each taker");

            fleet = Fleet([94, .. Enumerable.Repeat(11, 63)]);   // an average of 12, and not saturated: up to the average
            TickAt(fleet[1], Look + 1);
            Assert.True(AssignmentOf(fleet[0]) is { Count: 8 } b && b.Budget[7] == 10, "one not saturated filled its takers past the average");
        });

        runner.Test("rebalance: a saturated reactor gives to idle ones however busy the others are", () =>
        {
            Reactor[] fleet = Fleet([.. Enumerable.Repeat(100, 60), 0, 0, 0, 0]);   // an average of 93: 10 over it is past 100
            TickAt(fleet[60], Look + 1);
            Assert.True(Enumerable.Range(60, 4).All(i => GiverOf(fleet[i]) is not null), "an idle reactor was left idle next to saturated ones");
        });

        runner.Test("rebalance: a reactor already given to is not given to by another, and the next idlest is", () =>
        {
            Reactor[] fleet = Fleet(100, 0, 20, 100);
            Read(fleet[3], 100, Look - 8);   // giving to it since the look before, and stuck since
            GivingOf(fleet[3]) = Assign(Look - 8, fleet[1]);
            GiverOf(fleet[1]) = fleet[3];
            TickAt(fleet[2], Look + 1);
            Assert.True(AssignmentOf(fleet[0]) is { Count: 1 } assignment && ReferenceEquals(assignment.Takers[0], fleet[2]),
                "it was paired with one given to already, or with nobody");
            Assert.True(ReferenceEquals(GiverOf(fleet[1]), fleet[3]), "the other giver lost its taker");
        });

        runner.Test("rebalance: a reactor that didn't read for the look, or stops, is paired with nobody", () =>
        {
            Reactor[] fleet = Fleet(100, 0, 0);
            LoadLookOf(fleet[1]) = Look - 8;   // read for the look before, as one stuck since would have
            StopRequestedOf(fleet[2]) = true;
            TickAt(fleet[0], Look + 1);
            Assert.True(GivingOf(fleet[0]) is null, "it was given a taker that was stuck or stopping");

            fleet = Fleet(100, 0);
            StopRequestedOf(fleet[0]) = true;
            TickAt(fleet[1], Look + 1);
            Assert.True(AssignmentOf(fleet[0]) is null, "one that stops was given a taker");
        });

        runner.Test("rebalance: one reactor pairs them all for a look: the first to get to it", () =>
        {
            Reactor[] fleet = Fleet(100, 90, 0, 10);
            TickAt(fleet[3], Look + 1);
            Assert.Equal(Look, FleetOf(fleet[0]).Paired);
            Reactor.Assignment? first = AssignmentOf(fleet[1]);
            Volatile.Write(ref AssignmentOf(fleet[1]), null);
            TickAt(fleet[2], Look + 1);   // another reactor, the same tick
            Assert.True(AssignmentOf(fleet[1]) is null && first is not null, "the look was paired twice");
        });

        runner.Test("rebalance: a giver that weighed nothing for the look is left for the next, which comes soon", () =>
        {
            Reactor[] fleet = Fleet(100, 0);
            WeighedForOf(fleet[0]) = Look - 8;   // it didn't weigh for this look
            TickAt(fleet[1], Look + 1);
            Assert.True(AssignmentOf(fleet[0]) is null, "it was paired with nothing to give by");
            Assert.Equal(Look + 4, FleetOf(fleet[0]).NextLook);
        });

        runner.Test("rebalance: a giver that gave nothing gives more at its next round, and at the most it is left out until the look at the interval", () =>
        {
            Reactor[] fleet = Fleet(94, 90, 0);   // an average of 61
            TickAt(fleet[0], Look + 1);
            TickAt(fleet[0], Look + 2);   // gave nothing at half its distance
            Assert.True(GainOf(fleet[0]) == 0.75 && RestUntilOf(fleet[0]) < Look + 4, $"a gain of {GainOf(fleet[0])}, resting till {RestUntilOf(fleet[0]) - Look}");

            fleet = Fleet(94, 90, 0);
            GainOf(fleet[0]) = 1;
            TickAt(fleet[0], Look + 1);   // pairs, and takes its own pairing up
            Assert.True(GivingOf(fleet[0]) is { } giving && ReferenceEquals(giving.Takers[0], fleet[2]), "the busiest does not give to the idle one");
            TickAt(fleet[0], Look + 2);   // gave nothing: one connection is all its load, say
            Assert.True(GivingOf(fleet[0]) is null && GiverOf(fleet[2]) is null, "the taker was not let go of");

            long soon = FleetOf(fleet[0]).NextLook;
            Assert.Equal(Look + 4, soon);
            Read(fleet[0], 94, soon);
            Read(fleet[1], 90, soon);
            Read(fleet[2], 0, soon);
            TickAt(fleet[2], soon + 1);
            Assert.True(AssignmentOf(fleet[0]) is null, "one that gave nothing was paired again before the interval");
            Assert.True(AssignmentOf(fleet[1]) is { } next && ReferenceEquals(next.Takers[0], fleet[2]), "the next busiest was not given the idle one");
        });
    }

    private static void RegisterSchedule(Runner runner)
    {
        runner.Test("rebalance: a look that pairs anyone has the next three ticks after it, and one that pairs nobody at the interval, by the clock", () =>
        {
            Reactor[] fleet = Fleet(100, 0);
            TickAt(fleet[1], Look + 1);
            Assert.Equal(Look + 4, FleetOf(fleet[0]).NextLook);

            fleet = Fleet(50, 40);
            TickAt(fleet[1], Look + 1);
            Assert.Equal(Look + 8, FleetOf(fleet[0]).NextLook);

            fleet = Fleet(50, 40);
            TickAt(fleet[1], Look + 7);   // late: the next is far enough on to read two ticks before it
            Assert.Equal(Look + 16, FleetOf(fleet[0]).NextLook);
        });

        runner.Test("rebalance: a reactor weighs over the second tick before a look if the first read it 10 over the average, or saturated, and not while it rests", () =>
        {
            foreach ((int first, int average, bool giving, bool resting, bool weighs) in new[]
            {
                (50, 30, false, false, true), (35, 30, false, false, false), (100, 95, false, false, true), (100, 30, true, false, true), (50, 30, false, true, false),
            })
            {
                Reactor reactor = Fleet(0, 0)[0];
                Reactor.Fleet fleet = FleetOf(reactor);
                fleet.NextLook = Look + 8;
                fleet.Average = average;
                if (giving)
                {
                    GivingOf(reactor) = Assign(Look);   // a round, over at its next tick
                }
                if (resting)
                {
                    RestUntilOf(reactor) = Look + 16;
                }
                TickAt(reactor, Look + 5);
                Assert.True(!MeasuringOf(reactor), "it measured three ticks before the look");
                TickAt(reactor, Look + 6);
                Assert.True(MeasuringOf(reactor) && !WeighWindowOf(reactor), "it did not measure over the two ticks before the look, or weighed over the first");
                Busy(reactor, first);
                TickAt(reactor, Look + 7);
                string what = $"{FirstOf(reactor)}% over the first tick, against {average}{(giving ? ", giving" : "")}{(resting ? ", resting" : "")}";
                Assert.True(WeighWindowOf(reactor) == weighs && WeighingOf(reactor) == weighs, $"{what}: weighs {!weighs}");
                Thread.Sleep(20);   // the second tick asleep
                TickAt(reactor, Look + 8);
                Assert.True(!MeasuringOf(reactor) && !WeighingOf(reactor), "it went on measuring past the look");
                Assert.Equal(Look + 8, LoadLookOf(reactor));
                Assert.Equal(weighs ? Look + 8 : Look, WeighedForOf(reactor));
                Assert.Equal(Math.Max(FirstOf(reactor), LoadOf(reactor)), PeakOf(reactor));
            }
        });

        runner.Test("rebalance: a reactor whose look was paired without it stops measuring for it, and measures for the next", () =>
        {
            Reactor reactor = Fleet(0, 0)[0];
            FleetOf(reactor).NextLook = Look + 8;
            TickAt(reactor, Look + 6);
            Assert.True(MeasuringOf(reactor), "it did not measure for the look");
            FleetOf(reactor).NextLook = Look + 12;   // paired by another before this one read: the next look is three ticks on
            TickAt(reactor, Look + 9);
            Assert.True(!MeasuringOf(reactor) && LoadLookOf(reactor) == Look, "it went on measuring for a look that was gone");
            TickAt(reactor, Look + 10);
            Assert.True(MeasuringOf(reactor) && WeighLookOf(reactor) == Look + 12, "it did not measure for the next look");
        });

        runner.Test("rebalance: a fleet's first look is the next whole interval by the clock, the same for every reactor", () =>
        {
            var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { Rebalance = true, RebalanceIntervalMs = 2_000 } };
            Reactor a = new(0, config), b = new(1, config);
            JoinFleet(a);
            JoinFleet(b);
            long first = FleetOf(a).NextLook;
            Assert.True(ReferenceEquals(FleetOf(a), FleetOf(b)), "two reactors of one config have two fleets");
            Assert.True(first % 8 == 0 && first > Native.MonotonicMs / Reactor.TickMs, $"the first look is at tick {first}");
        });

        runner.Test("rebalance: the interval is in whole ticks, three at the least", () =>
        {
            foreach ((int ms, int ticks) in new[] { (2_000, 8), (2_100, 8), (750, 3), (250, 3), (0, 3), (3_600_000, 14_400) })
            {
                var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { Rebalance = true, RebalanceIntervalMs = ms } };
                Reactor reactor = new(0, config);
                JoinFleet(reactor);
                Assert.Equal(ticks, LookTicksOf(reactor));
            }
        });
    }

    private static void RegisterGiving(Runner runner)
    {
        runner.Test("rebalance: a giver gives until its next tick, saturated or not, and then lets its takers go", () =>
        {
            foreach ((int own, int ticks) in new[] { (94, 1), (100, 1) })
            {
                Reactor[] fleet = Fleet(own, 0);
                for (int tick = 1; tick <= ticks; tick++)
                {
                    TickAt(fleet[0], Look + tick);
                    Assert.True(GivingOf(fleet[0]) is { } giving && ReferenceEquals(giving.Takers[0], fleet[1]), $"{own} gives for {tick - 1} ticks");
                }
                TickAt(fleet[0], Look + ticks + 1);
                Assert.True(GivingOf(fleet[0]) is null && GiverOf(fleet[1]) is null, $"{own} gave for longer than {ticks}");
            }
        });

        runner.Test("rebalance: a pairing not taken up by the next tick but one is dropped, as its giver was stuck", () =>
        {
            Reactor[] fleet = Fleet(94, 0);
            TickAt(fleet[1], Look + 1);
            Assert.True(AssignmentOf(fleet[0]) is not null, "nobody was paired");
            TickAt(fleet[0], Look + 4);
            Assert.True(GivingOf(fleet[0]) is null && AssignmentOf(fleet[0]) is null && GiverOf(fleet[1]) is null, "a stale pairing was taken up");
        });

        runner.Test("rebalance: each connection is looked at once, as it first comes by, by what it weighed for the look", () =>
        {
            using Rig rig = new();
            TcpConnection[] conns = rig.Connections(4);
            foreach (TcpConnection conn in conns)
            {
                rig.Weigh(conn, 100);
            }
            rig.Give(250);

            // A first completion that takes next to nothing says nothing of what its connection weighs.
            foreach (TcpConnection conn in conns)
            {
                rig.Weigh(conn, 1);
            }
            Assert.True(conns[0].MoveState == TcpConnection.MoveCancelling && conns[1].MoveState == TcpConnection.MoveCancelling
                && ReferenceEquals(conns[0].MoveTo, rig.Other), "the first two that came by didn't go to the taker");
            Assert.True(conns[2].MoveState == TcpConnection.MoveNone && conns[3].MoveState == TcpConnection.MoveNone, "more went than there was room for");
            Assert.Equal(50L, GivingOf(rig.Reactor)!.Budget[0]);

            GivingOf(rig.Reactor)!.Budget[0] = 1_000;
            rig.Weigh(conns[2], 1);   // once looked at, it stays
            Assert.Equal(TcpConnection.MoveNone, conns[2].MoveState);
        });

        runner.Test("rebalance: a connection not weighed for the look is taken for what its completion took", () =>
        {
            using Rig rig = new();
            TcpConnection[] conns = rig.Connections(2);
            rig.Give(200);
            rig.Weigh(conns[0], 300);   // weighed nothing, and this one is too much
            Assert.Equal(TcpConnection.MoveNone, conns[0].MoveState);
            rig.Weigh(conns[1], 10);
            Assert.Equal(TcpConnection.MoveCancelling, conns[1].MoveState);
            Assert.Equal(190L, GivingOf(rig.Reactor)!.Budget[0]);
        });

        runner.Test("rebalance: connections are dealt round-robin to the takers with room for them", () =>
        {
            using Rig rig = new(takers: 2);
            TcpConnection[] conns = rig.Connections(5);
            foreach (TcpConnection conn in conns)
            {
                rig.Weigh(conn, 100);
            }
            rig.Give([200, 300]);
            foreach (TcpConnection conn in conns)
            {
                rig.Weigh(conn, 1);
            }
            Reactor?[] to = conns.Select(conn => conn.MoveState == TcpConnection.MoveCancelling ? conn.MoveTo : null).ToArray();
            Assert.True(ReferenceEquals(to[0], rig.Others[0]) && ReferenceEquals(to[1], rig.Others[1]) && ReferenceEquals(to[2], rig.Others[0])
                && ReferenceEquals(to[3], rig.Others[1]) && ReferenceEquals(to[4], rig.Others[1]), "not dealt in turn, or past a taker's room");
        });

        runner.Test("rebalance: a connection goes as the chances its weight adds up reach one, so the heavier the likelier, and the ones that go spread over those that come by", () =>
        {
            using Rig rig = new();
            TcpConnection[] even = rig.Connections(8);
            rig.Give(1_000, pickPerWeight: 0.0026);   // a little over a quarter of a chance each for 100
            foreach (TcpConnection conn in even)
            {
                rig.Weigh(conn, 100);
            }
            Assert.Equal("01000100", string.Concat(even.Select(conn => conn.MoveState == TcpConnection.MoveNone ? '0' : '1')));

            using Rig mixed = new();
            TcpConnection[] conns = mixed.Connections(8);
            mixed.Give(600, pickPerWeight: 1.0 / 600);   // half a chance for 300, a sixtieth for 10
            foreach ((TcpConnection conn, int i) in conns.Select((conn, i) => (conn, i)))
            {
                mixed.Weigh(conn, i % 2 == 0 ? 10 : 300);
            }
            Assert.Equal("01000100", string.Concat(conns.Select(conn => conn.MoveState == TcpConnection.MoveNone ? '0' : '1')));
        });

        runner.Test("rebalance: nothing goes to a taker whose ticker has not run since", () =>
        {
            using Rig rig = new();
            TcpConnection[] conns = rig.Connections(4);
            rig.Give(1_000);
            TickedAtOf(rig.Other) = Native.MonotonicMs - 1_000;   // stuck since
            foreach (TcpConnection conn in conns)
            {
                rig.Weigh(conn, 1);
            }
            Assert.True(conns.All(conn => conn.MoveState == TcpConnection.MoveNone), "one went to a reactor stuck in something");
        });

        runner.Test("rebalance: pinned connections and ones that are over stay, and the next that come by go for them", () =>
        {
            using Rig rig = new();
            TcpConnection[] conns = rig.Connections(4);
            conns[0].Pinned = true;
            conns[1].MarkClosed();
            rig.Give(20, pickPerWeight: 0.1);   // the first two to come by would go
            foreach (TcpConnection conn in conns)
            {
                rig.Weigh(conn, 10);
            }
            Assert.True(conns[0].MoveState == TcpConnection.MoveNone && conns[1].MoveState == TcpConnection.MoveNone, "a pinned one, or one that is over, went");
            Assert.True(conns[2].MoveState == TcpConnection.MoveCancelling && conns[3].MoveState == TcpConnection.MoveCancelling, "the next two did not go for them");
        });

        runner.Test("rebalance: a connection a taker can't take goes to the next", () =>
        {
            using Rig rig = new(takers: 2);
            TcpConnection[] conns = rig.Connections(2);
            StopRequestedOf(rig.Others[0]) = true;   // stopping since the pairing: it is given nothing
            rig.Give([1_000, 1_000]);
            foreach (TcpConnection conn in conns)
            {
                rig.Weigh(conn, 10);
            }
            Assert.True(conns.All(conn => ReferenceEquals(conn.MoveTo, rig.Others[1])), "a connection the first taker couldn't take stayed");
        });

        runner.Test("rebalance: a connection is weighed afresh on the reactor it came to", () =>
        {
            using Rig rig = new();
            TcpConnection conn = rig.Connections(1)[0];
            rig.Weigh(conn, 100);
            conn.LeaveFor(rig.Other);
            conn.ArriveOn(rig.Other);
            Assert.True(conn.Weight == 0 && conn.WeighedTick == long.MinValue, "what it weighed elsewhere came along");
        });

        runner.Test("rebalance: the first reading after a give halves the gain if it overshot, grows it by half if it fell short, within an eighth and one", () =>
        {
            foreach ((double gain, int reads, double after) in new[] { (0.5, 100, 0.75), (1.0, 100, 1.0), (0.5, 50, 0.5), (0.5, 0, 0.25), (0.125, 0, 0.125) })
            {
                Reactor reactor = Fleet(0, 0)[0];
                FleetOf(reactor).Average = 50;
                GainOf(reactor) = gain;
                GaveOf(reactor) = true;
                BeginMeasuring(reactor, Look);
                Busy(reactor, reads);
                ReadLoad(reactor, Look);
                Assert.True(GainOf(reactor) == after && !GaveOf(reactor), $"a gain of {gain} read {LoadOf(reactor)}% after a give: {GainOf(reactor)}");
            }
        });
    }

    private static void RegisterReading(Runner runner)
    {
        runner.Test("rebalance: a reactor reads the share of the tick before a look its thread was on a CPU", () =>
        {
            Reactor reactor = Fleet(0, 0)[0];
            BeginMeasuring(reactor, Look);
            long until = Native.ThreadCpuNs + 50_000_000;
            while (Native.ThreadCpuNs < until)
            {
                Thread.SpinWait(100);   // on a CPU for 50 ms, however long that takes on a busy machine
            }
            ReadLoad(reactor, Look);
            int spun = LoadOf(reactor);
            BeginMeasuring(reactor, Look + 8);
            Thread.Sleep(100);
            ReadLoad(reactor, Look + 8);
            int slept = LoadOf(reactor);
            Assert.True(spun > 0 && slept < 10, $"{spun}% for a tick spent spinning, and {slept}% for one spent asleep");
            Assert.Equal(Look + 8, LoadLookOf(reactor));
        });

        runner.Test("rebalance: a reactor kept from its completions, as by a handler that blocks, reads busy though its thread is off a CPU", () =>
        {
            Reactor reactor = Fleet(0, 0)[0];
            BeginMeasuring(reactor, Look);
            Thread.Sleep(100);
            WorkedOf(reactor) = Stopwatch.Frequency / 10;   // 100 ms, all of it outside the ring's wait
            ReadLoad(reactor, Look);
            Assert.True(LoadOf(reactor) >= 80, $"{LoadOf(reactor)}%");
        });

        runner.Test("rebalance: what a connection weighs is what its completions took in the tick before the look", () =>
        {
            using Rig rig = new();
            TcpConnection conn = rig.Connections(1)[0];
            WeighLookOf(rig.Reactor) = Look - 8;
            rig.Weigh(conn, 300);   // for the look before
            WeighLookOf(rig.Reactor) = Look;
            rig.Weigh(conn, 100);
            rig.Weigh(conn, 50);
            Assert.True(conn.Weight == 150 && conn.WeighedTick == Look, $"{conn.Weight} for look {conn.WeighedTick}");
        });

    }

    private static void RegisterFleet(Runner runner)
    {
        runner.Test("rebalance: off by default, and for a reactor alone, or numbered out of its fleet", () =>
        {
            foreach ((ServerConfig config, int id) in new[]
            {
                (new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions() }, 0),
                (new ServerConfig { ReactorCount = 1, Udp = null, Tcp = new TcpOptions { Rebalance = true } }, 0),
                (new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { Rebalance = true } }, 2),
            })
            {
                Reactor reactor = new(id, config);
                JoinFleet(reactor);
                Assert.True(FleetMembersOf(reactor).Length == 0, "it joined a fleet");
            }
            Assert.Equal(60_000, new TcpOptions().RebalanceIntervalMs);
        });

        runner.Test("rebalance: a fleet is the reactors of one config, not of an equal one", () =>
        {
            var tcp = new TcpOptions { Rebalance = true };
            var one = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = tcp };
            var other = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = tcp };
            Reactor a = new(0, one), b = new(0, other);
            JoinFleet(a);
            JoinFleet(b);
            Assert.True(!ReferenceEquals(FleetMembersOf(a), FleetMembersOf(b)), "two configs share a fleet");
        });

        runner.Test("rebalance: a reactor that has stopped leaves its fleet, lets its takers go, and not the one that came in its place", () =>
        {
            Reactor[] fleet = Fleet(94, 0);
            TickAt(fleet[0], Look + 1);
            Assert.True(ReferenceEquals(GiverOf(fleet[1]), fleet[0]), "nothing was paired");
            LeaveFleet(fleet[0]);
            Assert.True(GiverOf(fleet[1]) is null && !FleetMembersOf(fleet[1]).Contains(fleet[0]), "it did not leave, or kept its taker");

            var next = new Reactor(0, ConfigOf(fleet[1]));
            JoinFleet(next);
            LeaveFleet(fleet[0]);   // again: the one in its place stays
            Assert.True(FleetMembersOf(next).Contains(next), "the reactor that came in its place left with it");
        });

        // The test above has the giver pair itself and take the pairing up in the same tick. A look is paired by whichever
        // reactor gets to it first, though, and the giver takes its pairing up at its own next tick, which one that stops
        // in between (a stop over within a few passes, or a fault) never gets to.
        runner.Test("rebalance: a giver that stops before taking its pairing up lets its taker go, and the next look gives to it", () =>
        {
            Reactor[] fleet = Fleet(94, 0, 50);
            TickAt(fleet[2], Look + 1);   // the third pairs them; the giver has not ticked since
            Assert.True(AssignmentOf(fleet[0]) is { } assignment && ReferenceEquals(assignment.Takers[0], fleet[1]) && GivingOf(fleet[0]) is null,
                "94 was not paired with 0, or took the pairing up already");
            StopRequestedOf(fleet[0]) = true;   // its teardown
            LeaveFleet(fleet[0]);
            Assert.True(GiverOf(fleet[1]) is null, "the taker is still held by the giver that left");

            long next = FleetOf(fleet[1]).NextLook;
            Read(fleet[1], 0, next);
            Read(fleet[2], 94, next);
            TickAt(fleet[2], next + 1);
            Assert.True(GivingOf(fleet[2]) is { } giving && ReferenceEquals(giving.Takers[0], fleet[1]), "at the next look the busy reactor gave the idle one nothing");
        });

        // A host can start a reactor in the place of one that stopped: once that one has left; from OnFault, which runs
        // before a faulted one's teardown, and so before it is even stopping; or as soon as it has told one to stop, without
        // waiting for it. A pairing a look then makes for the one in its place, the stopped one leaves be: at its teardown,
        // giving or not, and at a late tick of its stop.
        runner.Test("rebalance: a reactor restarted in a stopped giver's place is paired with its taker, and the stopped one leaves that pairing be", () =>
        {
            foreach ((bool leftBefore, bool giving, bool toldToStop) in new[] { (true, false, false), (false, false, false), (false, true, false), (false, false, true) })
            {
                string stopped = leftBefore ? "left before"
                    : toldToStop ? "was told to stop, ticks in its stop, and leaves after"
                    : giving ? "faulted while giving, and leaves after" : "faulted, and leaves after";
                Reactor[] fleet = Fleet(94, 0);
                TickAt(fleet[giving ? 0 : 1], Look + 1);   // the giver pairs them and takes its pairing up in that tick, or the taker pairs them
                Assert.True(ReferenceEquals(GiverOf(fleet[1]), fleet[0]), "nothing was paired");
                if (leftBefore || toldToStop)
                {
                    StopRequestedOf(fleet[0]) = true;   // stopping; one that faults sets it only in its teardown, below
                }
                if (leftBefore)
                {
                    LeaveFleet(fleet[0]);
                }
                var restarted = new Reactor(0, ConfigOf(fleet[1]));
                JoinFleet(restarted);

                long next = FleetOf(fleet[1]).NextLook;
                Read(restarted, 94, next);
                Read(fleet[1], 0, next);
                TickAt(fleet[1], next + 1);
                Assert.True(AssignmentOf(restarted) is { } assignment && ReferenceEquals(assignment.Takers[0], fleet[1]),
                    $"the one in its place, busy, was not paired with the idle one (the stopped one {stopped})");
                if (leftBefore)
                {
                    continue;   // its teardown is behind it
                }

                if (toldToStop)
                {
                    TickAt(fleet[0], next + 2);   // stuck since the look, it ticks in its stop at last: it drops its pairing
                }
                StopRequestedOf(fleet[0]) = true;   // its teardown
                LeaveFleet(fleet[0]);
                Assert.True(ReferenceEquals(GiverOf(fleet[1]), restarted),
                    $"the stopped one let go of the pairing made for the one in its place (it {stopped})");
            }
        });

        // A look on another thread can read a reactor as live just before it stops, and write the pairing once LeaveFleet has
        // run, which leaves nothing to let the taker go: after a stop or a fault alike, though a fault, which sets
        // _stopRequested only in Teardown, leaves the look longer to read it as live.
        runner.Test("rebalance: a pairing written after its giver left the fleet does not hold the taker", () =>
        {
            Reactor[] fleet = Fleet(94, 0, 50);
            FleetOf(fleet[0]).Paired = Look;   // the look, on another thread, which has read the giver as live
            StopRequestedOf(fleet[0]) = true;   // the giver's teardown
            LeaveFleet(fleet[0]);
            GiverOf(fleet[1]) = fleet[0];   // the look's writes, after it
            AssignmentOf(fleet[0]) = Assign(Look, fleet[1]);
            FleetOf(fleet[0]).NextLook = Look + 4;   // a look that pairs anyone has the next three ticks after it

            long next = FleetOf(fleet[1]).NextLook;
            Read(fleet[1], 0, next);
            Read(fleet[2], 94, next);
            TickAt(fleet[2], next + 1);
            Assert.True(GivingOf(fleet[2]) is { } giving && ReferenceEquals(giving.Takers[0], fleet[1]), "the taker is still held by a giver that left before it was paired");
        });

        // A giver told to stop gives nothing more, but one stuck, in a handler that blocks say, neither ticks nor leaves its
        // fleet until it gets out.
        runner.Test("rebalance: a giver that is stopping holds its taker no longer, and its late tick leaves the next pairing be", () =>
        {
            Reactor[] fleet = Fleet(94, 0, 50);
            TickAt(fleet[2], Look + 1);   // the third pairs them; the giver has not ticked since
            Assert.True(AssignmentOf(fleet[0]) is { } assignment && ReferenceEquals(assignment.Takers[0], fleet[1]), "nothing was paired");
            StopRequestedOf(fleet[0]) = true;   // told to stop, and stuck

            long next = FleetOf(fleet[1]).NextLook;
            Read(fleet[1], 0, next);
            Read(fleet[2], 94, next);
            TickAt(fleet[2], next + 1);
            Assert.True(GivingOf(fleet[2]) is { } giving && ReferenceEquals(giving.Takers[0], fleet[1]),
                "at the next look the busy reactor gave nothing to the one the stopping giver held");

            TickAt(fleet[0], next + 2);   // out at last, it ticks in its stop: it drops its pairing
            Assert.True(ReferenceEquals(GiverOf(fleet[1]), fleet[2]), "the stopping giver let go of the pairing made since");
        });
    }

    // Reactors of one fleet, with an interval of 2 s, that read these loads for Look and weighed for it: a point of load
    // weighs 10, and the squares of the weights add up to 10,000.
    private static Reactor[] Fleet(params int[] loads)
    {
        var config = new ServerConfig { ReactorCount = loads.Length, Udp = null, Tcp = new TcpOptions { Rebalance = true, RebalanceIntervalMs = 2_000 } };
        Reactor[] fleet = loads.Select((_, i) => new Reactor(i, config)).ToArray();
        foreach (Reactor reactor in fleet)
        {
            JoinFleet(reactor);
        }
        for (int i = 0; i < loads.Length; i++)
        {
            Read(fleet[i], loads[i], Look);
            TickedAtOf(fleet[i]) = Native.MonotonicMs;
        }
        FleetOf(fleet[0]).NextLook = Look;
        return fleet;
    }

    private static void Read(Reactor reactor, int percent, long look)
    {
        LoadOf(reactor) = percent;
        PeakOf(reactor) = percent;
        LoadLookOf(reactor) = look;
        WeighedForOf(reactor) = look;
        WeightOf(reactor) = 10L * percent;
        WeightSqOf(reactor) = 10_000;
    }

    private static void TickAt(Reactor reactor, long tick)
    {
        reactor.NowMs = tick * Reactor.TickMs;
        BalanceTick(reactor);
    }

    private static Reactor.Assignment Assign(long look, params Reactor[] takers)
    {
        var assignment = new Reactor.Assignment(look);
        foreach (Reactor taker in takers)
        {
            assignment.Takers[assignment.Count++] = taker;
        }
        return assignment;
    }

    // Since its reading began, as busy as this: the share of the time kept from the ring's wait, which a reading goes by
    // when its thread was on a CPU for less.
    private static void Busy(Reactor reactor, int percent)
    {
        var clock = Stopwatch.StartNew();
        Thread.Sleep(30);
        WorkedOf(reactor) = percent >= 100 ? Stopwatch.Frequency : clock.ElapsedTicks * percent / 100;
    }

    /// <summary>A reactor with a ring, so its moves can begin, next to idle ones to give to; weighing for Look, then giving for it.</summary>
    private sealed class Rig : IDisposable
    {
        private readonly Ring _ring = Ring.Create(64);
        public readonly Reactor Reactor;
        public readonly Reactor[] Others;

        public Rig(int takers = 1)
        {
            Reactor[] fleet = Fleet([94, .. Enumerable.Repeat(0, takers)]);
            (Reactor, Others) = (fleet[0], fleet[1..]);
            RingOf(Reactor) = _ring;
            WeighLookOf(Reactor) = Look;
            Reactor.NowMs = Native.MonotonicMs;   // the clock the giving goes by
        }

        public Reactor Other => Others[0];

        public TcpConnection[] Connections(int count) => Enumerable.Range(0, count).Select(_ =>
        {
            var conn = new TcpConnection(Reactor, -1, 64, 8);
            conn.InitRefs();
            Track(Reactor, conn);
            return conn;
        }).ToArray();

        public void Weigh(TcpConnection conn, long took) => WeighOf(Reactor, conn, took);

        // Giving for Look, the first takers this much each: of the connections that come by, every one that fits goes,
        // or one as the chances its weight adds up reach one.
        public void Give(long room, double pickPerWeight = 1) => Give([room], pickPerWeight);

        public void Give(long[] rooms, double pickPerWeight = 1)
        {
            Reactor.Assignment assignment = Assign(Look, Others[..rooms.Length]);
            rooms.CopyTo(assignment.Budget, 0);
            foreach (Reactor taker in Others)
            {
                TickedAtOf(taker) = Native.MonotonicMs;
            }
            assignment.PickPerWeight = pickPerWeight;
            BeginGiving(Reactor, assignment, Look + 1);
            Assert.True(GivingOf(Reactor) is not null, "the rig's reactor does not give");
        }

        public void Dispose() => _ring.Dispose();
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "JoinFleet")]
    private static extern void JoinFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "LeaveFleet")]
    private static extern void LeaveFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "BalanceTick")]
    private static extern void BalanceTick(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "BeginMeasuring")]
    private static extern void BeginMeasuring(Reactor reactor, long look);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ReadLoad")]
    private static extern void ReadLoad(Reactor reactor, long look);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "BeginGiving")]
    private static extern void BeginGiving(Reactor reactor, Reactor.Assignment assignment, long now);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Weigh")]
    private static extern void WeighOf(Reactor reactor, TcpConnection conn, long took);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Track")]
    private static extern void Track(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_config")]
    private static extern ref readonly ServerConfig ConfigOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_fleetOf")]
    private static extern ref Reactor.Fleet? FleetField(Reactor reactor);

    private static Reactor.Fleet FleetOf(Reactor reactor) => FleetField(reactor)!;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_fleet")]
    private static extern ref Reactor?[] FleetMembersOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lookTicks")]
    private static extern ref int LookTicksOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_loadPercent")]
    private static extern ref int LoadOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_loadPeak")]
    private static extern ref int PeakOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_firstPercent")]
    private static extern ref int FirstOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_loadLook")]
    private static extern ref long LoadLookOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_tickedAtMs")]
    private static extern ref long TickedAtOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_measuring")]
    private static extern ref bool MeasuringOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_weighWindow")]
    private static extern ref bool WeighWindowOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_weighing")]
    private static extern ref bool WeighingOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_worked")]
    private static extern ref long WorkedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_weighLook")]
    private static extern ref long WeighLookOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_weight")]
    private static extern ref long WeightOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_weightSq")]
    private static extern ref double WeightSqOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_weighedFor")]
    private static extern ref long WeighedForOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_assignment")]
    private static extern ref Reactor.Assignment? AssignmentOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_giving")]
    private static extern ref Reactor.Assignment? GivingOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_giver")]
    private static extern ref Reactor? GiverOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_restUntil")]
    private static extern ref long RestUntilOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_gain")]
    private static extern ref double GainOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_gave")]
    private static extern ref bool GaveOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_stopRequested")]
    private static extern ref bool StopRequestedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ring")]
    private static extern ref Ring RingOf(Reactor reactor);
}
