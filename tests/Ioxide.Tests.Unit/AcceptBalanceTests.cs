using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Which reactor a busy one hands a socket it accepts to (<see cref="TcpOptions.AcceptBalance"/>). The rules run on cards
/// and balancers alone, on readings put there by hand at a time of the test's, each balancer planning (Plan) and drawing
/// (Draw) as its reactor would at its tick and at each accept, with a seed of its own. What the reactor does around them,
/// joining, leaving, reading itself at its tick by its own clocks and handing a socket on, runs on reactors that never run.
/// </summary>
internal static class AcceptBalanceTests
{
    // Every test sets what it tests; the rest is out of the way.
    private static readonly AcceptBalanceOptions Open = new() { StartAfterMs = 0, MinLifetimeMs = 0 };
    private static readonly AcceptBalanceOptions OpenCpu = Open with { Reading = LoadReading.CpuTime };

    // The time of the readings: any will do, as nothing here reads a clock.
    private const long Now = 1_000_000;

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
                Assert.True(BalancerOf(reactor) is null && CardOf(reactor) is null, "it joined a fleet");
            }
        });

        runner.Test("accept balance: a setting out of range is refused when the reactor is made", () =>
        {
            foreach (AcceptBalanceOptions bad in new[]
            {
                Open with { StartAfterMs = -1 }, Open with { MinLifetimeMs = -1 }, Open with { BusyFromPercent = 101 },
                Open with { UnderMeanPercent = -1 }, Open with { LighterByPercent = 101 }, Open with { FillPercent = -1 },
                Open with { MinFreeBuffersPercent = -1 }, Open with { MinFreeBuffersPercent = 101 },
                Open with { Reading = (LoadReading)2 },
            })
            {
                var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = bad } };
                Assert.Throws<ArgumentOutOfRangeException>(() => new Reactor(0, config));
            }
        });

        runner.Test("accept balance: a reactor hands nothing on before it has run StartAfterMs", () =>
        {
            Fleet fleet = Planned(Open with { StartAfterMs = 10_000 }, [100, 0]);   // joined at Now
            fleet.Balancer[0].Plan(Now + 10_000 - 1, Now);
            Assert.True(!HandsOn(fleet.Balancer[0]), "it handed a socket on before it had run StartAfterMs");
            fleet.Balancer[0].Plan(Now + 10_000, Now);
            Assert.True(HandsOn(fleet.Balancer[0]), "it kept its sockets past StartAfterMs");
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
                Fleet fleet = Planned(Open with { BusyFromPercent = busyFrom }, loads);
                Assert.True(fleet.Balancer[0].Giving == gives,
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
                Fleet fleet = Planned(Open with { UnderMeanPercent = underMean, LighterByPercent = lighterBy }, loads);
                for (int i = 0; i < 20; i++)
                {
                    LoadCard? picked = fleet.Balancer[0].Giving ? fleet.Balancer[0].Draw(Now) : null;
                    Assert.True(to is { } taker ? ReferenceEquals(picked, fleet.Card[taker]) : picked is null,
                        $"at [{string.Join(", ", loads)}] it picked {fleet.Name(picked)}, not {to?.ToString() ?? "nobody"}");
                }
            }
        });

        runner.Test("accept balance: the reactors that may take are drawn in proportion to how far under the mean they read", () =>
        {
            Fleet fleet = Planned(Open, [100, 40, 10, 50]);   // the mean is 50: 10 and 40 under it
            var picked = new int[4];
            for (int i = 0; i < 5_000; i++)
            {
                picked[fleet.IndexOf(fleet.Balancer[0].Draw(Now))]++;
            }
            Assert.True(picked[0] == 0 && picked[3] == 0 && picked[1] is > 800 and < 1_200 && picked[2] is > 3_800 and < 4_200,
                $"of 5,000: {picked[1]} to the one 10 under, {picked[2]} to the one 40 under, {picked[3]} to the one at the mean");
        });

        runner.Test("accept balance: a reactor is passed over once what it took since its reading fills FillPercent of its way to the mean", () =>
        {
            // 20 connections between them read 100 points: 5 a connection. The idle one is 50 under the mean. What it took
            // counts from its count at its reading, 0 there or not.
            foreach ((int fill, int room, int startedAtLastTick) in new[] { (50, 5, 0), (100, 10, 0), (50, 5, 1_000) })
            {
                Fleet fleet = Planned(Open with { FillPercent = fill }, [100, 0], live: [10, 10]);
                fleet.Card[1].StartedTotalAtLastTick = startedAtLastTick;
                for (int took = 0; took <= room; took++)
                {
                    fleet.Card[1].StartedTotal = startedAtLastTick + took;
                    LoadCard? picked = fleet.Balancer[0].Draw(Now);
                    Assert.True(took < room ? ReferenceEquals(picked, fleet.Card[1]) : picked is null,
                        $"with FillPercent {fill}, having taken {took} since its reading at {startedAtLastTick} started, it was {(picked is null ? "passed over" : "picked")}");
                }
            }
        });

        runner.Test("accept balance: while the server's connections live shorter than MinLifetimeMs every reactor keeps what it accepts", () =>
        {
            // 80 connections between them. The busy one's own last long (it hands the short ones on, and they end on the
            // other): 6 ending a tick there make them live 80 / 6 ticks, 3.3 s; 4 a tick, 5 s.
            foreach ((int minLifetime, int endedPerTick, bool gives) in new[] { (4_000, 6, false), (4_000, 4, true), (0, 80, true) })
            {
                Fleet fleet = Planned(Open with { MinLifetimeMs = minLifetime }, [100, 0], live: [40, 40]);
                fleet.Card[1].AvgEndedPerTickX256 = endedPerTick * 256;
                fleet.Balancer[0].Plan(Now, Now);
                Assert.True(fleet.Balancer[0].Giving == gives,
                    $"with {endedPerTick} of 80 connections ending a tick and MinLifetimeMs {minLifetime} it {(gives ? "kept" : "handed on")} what it accepts");
            }
        });

        runner.Test("accept balance: with no connection live on any reactor a busy one keeps what it accepts, as nothing tells what one costs", () =>
        {
            // Busy with other work: priced at nothing, a connection would fit the other's room any number of times.
            Fleet fleet = Planned(Open, [100, 0], live: [0, 0]);
            Assert.True(!fleet.Balancer[0].Giving, "with no connection live it hands sockets on");
            foreach (int on in new[] { 0, 1 })
            {
                fleet = Planned(Open, [100, 0], live: [0, 0]);
                fleet.Card[on].ConnectionsAtLastTick = 1;
                fleet.Balancer[0].Plan(Now, Now);
                Assert.True(HandsOn(fleet.Balancer[0]), $"with a connection live on reactor {on} it keeps what it accepts");
            }
        });

        runner.Test("accept balance: a reactor that is stopping, stuck, or out of group ids is neither drawn nor in the mean", () =>
        {
            // At 0%, and in the mean, it would make it 46 and the one at 50 no taker; drawn, it would take every draw.
            Fleet fleet = Planned(Open, [90, 0, 50]);
            fleet.Card[1].LastTickMs = Now - (2 * Reactor.TickMs) - 1;
            fleet.Balancer[0].Plan(Now, Now);
            for (int i = 0; i < 20; i++)
            {
                Assert.True(ReferenceEquals(fleet.Balancer[0].Draw(Now), fleet.Card[2]), "the one at 50 was not drawn beside a stuck one");
            }

            fleet = Planned(Open, [90, 0, 50]);
            fleet.Card[1].Stopping = true;
            fleet.Balancer[0].Plan(Now, Now);
            Assert.True(ReferenceEquals(fleet.Balancer[0].Draw(Now), fleet.Card[2]), "the one at 50 was not drawn beside a stopping one");

            fleet = Planned(Open, [90, 0, 50], incremental: true);
            fleet.Card[1].FreeGroupIdsAtLastTick = 0;
            fleet.Balancer[0].Plan(Now, Now);
            for (int i = 0; i < 20; i++)
            {
                Assert.True(ReferenceEquals(fleet.Balancer[0].Draw(Now), fleet.Card[2]), "the one at 50 was not drawn beside a full one");
            }
        });

        runner.Test("accept balance: in incremental mode a reactor takes no more sockets than it had group ids left at its reading", () =>
        {
            Fleet fleet = Planned(Open, [100, 0], live: [100_000, 100_000], incremental: true);   // connections that cost next to nothing: only the group ids limit it
            fleet.Card[1].FreeGroupIdsAtLastTick = 2;
            for (int took = 0; took <= 2; took++)
            {
                fleet.Card[1].StartedTotal = took;
                LoadCard? picked = fleet.Balancer[0].Draw(Now);
                Assert.True(took < 2 ? ReferenceEquals(picked, fleet.Card[1]) : picked is null,
                    $"with 2 group ids left at its reading and {took} taken since, it was {(picked is null ? "passed over" : "drawn")}");
            }
        });

        runner.Test("accept balance: on the shared ring a reactor with no free buffers past MinFreeBuffersPercent is neither drawn nor in the mean", () =>
        {
            // As a full one in incremental mode: at 0%, and in the mean, it would make it 46 and the one at 50 no taker.
            foreach (int spare in new[] { 0, -1 })
            {
                Fleet fleet = Planned(Open, [90, 0, 50]);
                fleet.Card[1].SpareBuffersAtLastTick = spare;
                fleet.Balancer[0].Plan(Now, Now);
                for (int i = 0; i < 20; i++)
                {
                    Assert.True(ReferenceEquals(fleet.Balancer[0].Draw(Now), fleet.Card[2]),
                        $"the one at 50 was not drawn beside one with {spare} free buffers past MinFreeBuffersPercent");
                }
            }
        });

        runner.Test("accept balance: on the shared ring a reactor takes no more sockets than it had free buffers past MinFreeBuffersPercent at its reading", () =>
        {
            Fleet fleet = Planned(Open, [100, 0], live: [100_000, 100_000]);   // connections that cost next to nothing: only the buffers limit it
            Assert.True(fleet.Card[1].SpareBuffersAtLastTick == int.MaxValue,
                $"a reactor with no ring to count joined with a limit of {fleet.Card[1].SpareBuffersAtLastTick} sockets");
            fleet.Card[1].SpareBuffersAtLastTick = 2;
            for (int took = 0; took <= 2; took++)
            {
                fleet.Card[1].StartedTotal = took;
                LoadCard? picked = fleet.Balancer[0].Draw(Now);
                Assert.True(took < 2 ? ReferenceEquals(picked, fleet.Card[1]) : picked is null,
                    $"with 2 free buffers past its reserve at its reading and {took} taken since, it was {(picked is null ? "passed over" : "drawn")}");
            }
        });

        runner.Test("accept balance: on the shared ring a reactor counts its free buffers from the start, not from its first tick", () =>
        {
            // Joined with the ring's head read: 32 of 32 free, 8 kept, and 7 free, one short of them.
            foreach ((ushort head, int spare) in new (ushort, int)[] { (0, 24), (25, -1) })
            {
                var card = new LoadCard(null, false);
                var balancer = new AcceptBalancer(Open, [card], card, Reactor.TickMs, seed: 1);
                balancer.Join(Sample(Now, live: 0) with { RingHeadKnown = true, RingTail = 32, RingHead = head, RingEntries = 32 });
                Assert.True(card.SpareBuffersAtLastTick == spare,
                    $"with {(ushort)(32 - head)} of 32 free and 8 kept it joined with {card.SpareBuffersAtLastTick} to spare, not {spare}");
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
                int got = AcceptBalancer.SpareBuffers(tail, head, entries, percent);
                Assert.True(got == spare, $"tail {tail}, head {head} of {entries} keeping {percent}%: {got} spare, not {spare}");

                // And as a reading: one with the ring's head read, from the kernel at the tick.
                Fleet fleet = Planned(Open with { MinFreeBuffersPercent = percent }, [0, 0]);
                fleet.Balancer[1].Tick(Sample(Now + Reactor.TickMs, live: 10) with { RingHeadKnown = true, RingTail = tail, RingHead = head, RingEntries = entries }, Now);
                Assert.True(fleet.Card[1].SpareBuffersAtLastTick == spare,
                    $"tail {tail}, head {head} of {entries} keeping {percent}%: read {fleet.Card[1].SpareBuffersAtLastTick} spare, not {spare}");
            }
        });

        runner.Test("accept balance: connections that ended since a reactor's reading make no room before its next one", () =>
        {
            // Room for 5 at 5 points a connection. It took 5 and lost 5 since: a wave of connections reconnecting together.
            Fleet fleet = Planned(Open, [100, 0], live: [10, 10]);
            fleet.Card[1].StartedTotal = 5;
            Assert.True(fleet.Balancer[0].Draw(Now) is null, "five that left made room for more");
        });

        runner.Test("accept balance: sockets on their way to a reactor count as taken", () =>
        {
            // As in the FillPercent test: room for 5 at 5 points a connection. None started there yet.
            Fleet fleet = Planned(Open, [100, 0], live: [10, 10]);
            for (int i = 0; i < 5; i++)
            {
                LoadCard? picked = fleet.Balancer[0].Draw(Now);
                Assert.True(ReferenceEquals(picked, fleet.Card[1]), $"the socket {i + 1} was kept");
                Interlocked.Increment(ref picked!.PendingHandoffs);   // on its way, as its reactor hands it over
            }
            Assert.True(fleet.Balancer[0].Draw(Now) is null, "a sixth went to a reactor with five on their way and room for five");
        });

        runner.Test("accept balance: a reactor counts the connections that end between its readings", () =>
        {
            // Read as the reactor reads itself at its tick, its live connections its slots in use, set here by hand.
            Reactor reactor = Reactors(new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } }, [0, 0])[0];
            LoadCard card = CardOf(reactor)!;
            card.StartedTotal += 10;   // 10 started since its last reading, and it has 4 more than then: 6 ended
            SlotsUsedOf(reactor) += 4;
            ReadLoad(reactor);
            Assert.Equal(6 * 256 / 4, card.AvgEndedPerTickX256);
            ReadLoad(reactor);   // none since
            Assert.Equal(6 * 256 / 4 * 3 / 4, card.AvgEndedPerTickX256);
        });

        runner.Test("accept balance: nothing goes between reactors that are evenly busy", () =>
        {
            foreach (int[] loads in new[] { new[] { 80, 80, 80, 80 }, [100, 95, 91, 100], [60, 55, 51, 59] })
            {
                Fleet fleet = Planned(Open, loads);
                for (int from = 0; from < loads.Length; from++)
                {
                    AcceptBalancer balancer = fleet.Balancer[from];
                    Assert.True(!balancer.Giving || balancer.Draw(Now) is null, $"at [{string.Join(", ", loads)}] reactor {from} handed a socket on");
                }
            }
        });

        runner.Test("accept balance: never to a reactor that is stopping, or whose tick is overdue, or that has left", () =>
        {
            Fleet fleet = Planned(Open, [100, 0, 0, 0]);
            fleet.Card[1].Stopping = true;
            fleet.Card[2].LastTickMs = Now - (2 * Reactor.TickMs) - 1;   // stuck since
            fleet.Slots[3] = null;   // as its reactor leaves
            for (int i = 0; i < 50; i++)
            {
                Assert.True(fleet.Balancer[0].Draw(Now) is null, "a socket went to one that stops, is stuck, or has left");
            }

            fleet.Card[2].LastTickMs = Now - Reactor.TickMs;   // a tick late is no more than a busy pass
            bool drawn = false;
            for (int i = 0; i < 100 && !drawn; i++)
            {
                drawn = ReferenceEquals(fleet.Balancer[0].Draw(Now), fleet.Card[2]);
            }
            Assert.True(drawn, "it was taken for stuck");
        });

        runner.Test("accept balance: reading its CPU time (LoadReading.CpuTime), a reactor reads itself busy for its time on a CPU alone, and opens no schedstat file", () =>
        {
            // Its readings taken on this thread, which is the reactor's thread here.
            var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = OpenCpu } };
            var reactor = new Reactor(0, config);
            JoinAcceptFleet(reactor);
            LoadCard card = CardOf(reactor)!;
            try
            {
                Assert.True(SchedStatFdOf(reactor) == -1, "it opened a schedstat file it never reads");
                long from = Native.MonotonicNs, until = Native.ThreadCpuNs + 100_000_000;
                while (Native.ThreadCpuNs < until)
                {
                    Thread.SpinWait(100);   // on a CPU for 100 ms, however long that takes on a busy machine
                }
                ReadLoad(reactor);
                int spun = card.BusyPercent;
                long spunMs = Math.Max(1, (Native.MonotonicNs - from) / 1_000_000);
                Thread.Sleep(200);   // as a handler that blocks: off a CPU, out of the wait
                ReadLoad(reactor);
                int asleep = card.BusyPercent;
                // At least 100 ms on a CPU over the time the spin took, but for the moment from the join to the spin.
                Assert.True(spun + 5 >= 10_000 / spunMs && asleep <= 10,
                    $"{spun}% for {spunMs} ms of which it spun 100, and {asleep}% for a tick spent asleep");
            }
            finally
            {
                LeaveAcceptFleet(reactor);
            }
        });

        runner.Test("accept balance: by default a reactor reads itself busy for the time its thread spends out of its loop's wait, on a CPU or asleep, and idle for the time it waits there", () =>
        {
            // Its readings taken on this thread, which is the reactor's thread here. Its loop never runs: the time it would
            // spend in its wait is time this thread spends asleep and puts on the wait's count by hand.
            var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } };
            var reactor = new Reactor(0, config);
            JoinAcceptFleet(reactor);
            LoadCard card = CardOf(reactor)!;
            int schedStat = SchedStatFdOf(reactor);
            try
            {
                long from = Native.MonotonicNs;
                Thread.Sleep(200);
                LoopWaitNsOf(reactor) += Native.MonotonicNs - from;
                ReadLoad(reactor);
                int waited = card.BusyPercent;
                long waitedAt = card.LastTickMs;
                Thread.Sleep(200);   // as a handler that blocks
                ReadLoad(reactor);
                int asleep = card.BusyPercent;
                SpinFor(200);   // as a handler that computes
                ReadLoad(reactor);
                int spun = card.BusyPercent;
                Assert.True(waited <= 10 && asleep >= 90 && spun >= 90,
                    $"{waited}% for a tick in its wait, {asleep}% for one asleep out of it, {spun}% for one on a CPU out of it");
                Assert.True(card.LastTickMs >= waitedAt + 350, "the reading's time stood still");   // a coarse clock
            }
            finally
            {
                LeaveAcceptFleet(reactor);
            }
            Assert.True(SchedStatFdOf(reactor) == -1
                && !(new FileInfo($"/proc/self/fd/{schedStat}").LinkTarget?.EndsWith("/schedstat") ?? false),
                $"its schedstat file, {schedStat}, is still open after it left");
        });

        runner.Test("accept balance: a reactor reads itself busy for the time its thread spends on a CPU or waiting for one, in its loop's wait too, where the kernel does its I/O", () =>
        {
            // On a thread of its own, the reactor's here, pinned to one CPU: alone there, then with another thread spinning
            // there, so that it has about half of that CPU and waits for it the rest of the time. All of its time is put on
            // its wait's count, as the kernel's work in the wait is.
            var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } };
            var reactor = new Reactor(0, config);
            int cpu = FirstAllowedCpu(), alone = 0, shared = 0;
            long cpuShare = 0;
            ExceptionDispatchInfo? failed = null;
            var measured = new Thread(() =>
            {
                try
                {
                    PinTo(cpu);
                    JoinAcceptFleet(reactor);
                    if (SchedStatFdOf(reactor) < 0)
                    {
                        throw new SkipException("the kernel keeps no schedstat file: a reactor reads its CPU time alone");
                    }
                    LoadCard card = CardOf(reactor)!;
                    SpinInWait(reactor, 200);
                    ReadLoad(reactor);
                    alone = card.BusyPercent;
                    using (new Spinner(cpu))
                    {
                        // Until a tick the other thread took its share of: on a machine whose CPUs are taken by other
                        // things the scheduler may keep it off for a while.
                        for (int attempt = 0; attempt < 5 && (attempt == 0 || cpuShare > 75); attempt++)
                        {
                            long cpuFrom = Native.ThreadCpuNs, from = Native.MonotonicNs;
                            SpinInWait(reactor, 200);
                            cpuShare = (Native.ThreadCpuNs - cpuFrom) * 100 / (Native.MonotonicNs - from);
                            ReadLoad(reactor);
                            shared = card.BusyPercent;
                        }
                    }
                }
                catch (Exception e)
                {
                    failed = ExceptionDispatchInfo.Capture(e);
                }
                finally
                {
                    LeaveAcceptFleet(reactor);
                }
            }) { Name = "test-measured" };
            measured.Start();
            measured.Join();
            failed?.Throw();
            if (cpuShare > 75)
            {
                throw new SkipException($"the CPU it shared gave it {cpuShare}% of the time: it hardly waited for it");
            }
            Assert.True(alone >= 90 && shared >= 90,
                $"{alone}% for a tick on a CPU in its wait, {shared}% for one sharing that CPU, on it {cpuShare}% of the time");
        });

        runner.Test("accept balance: a reading is the share of the time since the last its reactor was busy: on a CPU or waiting for one, or out of its loop's wait, whichever is more", () =>
        {
            Assert.Equal(90, AcceptBalancer.BusyPercent(100, cpuNs: 90, cpuWaitNs: 0, loopWaitNs: 95));   // the kernel's I/O, in the wait
            Assert.Equal(80, AcceptBalancer.BusyPercent(100, cpuNs: 10, cpuWaitNs: 0, loopWaitNs: 20));   // a handler that blocks
            Assert.Equal(70, AcceptBalancer.BusyPercent(100, cpuNs: 30, cpuWaitNs: 40, loopWaitNs: 80));   // waiting for a CPU
            Assert.Equal(100, AcceptBalancer.BusyPercent(100, cpuNs: 101, cpuWaitNs: 0, loopWaitNs: 0));   // never past the window
            Assert.Equal(50, AcceptBalancer.BusyPercent(100, cpuNs: 50, cpuWaitNs: -1_000, loopWaitNs: 100));   // its source lost
            Assert.Equal(0, AcceptBalancer.BusyPercent(0, cpuNs: 0, cpuWaitNs: 0, loopWaitNs: 0));
            Assert.Equal(40, AcceptBalancer.CpuPercent(100, cpuNs: 40));   // its CPU time alone (LoadReading.CpuTime)
            Assert.Equal(100, AcceptBalancer.CpuPercent(100, cpuNs: 101));
            Assert.Equal(0, AcceptBalancer.CpuPercent(0, cpuNs: 0));

            // At its ticks, from what its thread and its loop spent since the last, in whole percent.
            Fleet fleet = Planned(Open, [0, 0]);   // joined at Now
            AcceptBalancer balancer = fleet.Balancer[0];
            balancer.Tick(Sample(Now + 200, live: 10, cpuNs: 50_000_000), Now);   // 50 of 200 ms on a CPU, the rest in its wait
            Assert.Equal(25, fleet.Card[0].BusyPercent);
            balancer.Tick(Sample(Now + 300, live: 10, cpuNs: 149_900_000), Now);   // 99.9 of 100 ms
            Assert.Equal(99, fleet.Card[0].BusyPercent);
            Assert.Equal(Now + 300, fleet.Card[0].LastTickMs);
            long waited = ((Now + 300) * 1_000_000) - 149_900_000;   // its wait's count then
            balancer.Tick(Sample(Now + 400, live: 10, cpuNs: 169_900_000, cpuWaitNs: 30_000_000, loopWaitNs: waited + 10_000_000), Now);
            Assert.Equal(90, fleet.Card[0].BusyPercent);   // 20 ms on a CPU and 30 waiting for one, but 90 out of its wait

            // The same, read by its CPU time: 20 of the 100 ms.
            Fleet byCpu = Planned(OpenCpu, [0, 0]);
            byCpu.Balancer[0].Tick(Sample(Now + 300, live: 10, cpuNs: 149_900_000), Now);
            byCpu.Balancer[0].Tick(Sample(Now + 400, live: 10, cpuNs: 169_900_000, cpuWaitNs: 30_000_000, loopWaitNs: waited + 10_000_000), Now);
            Assert.Equal(20, byCpu.Card[0].BusyPercent);
        });

        runner.Test("accept balance: a tick that comes long after the last, past a long pass, reads how busy the reactor was over all that time and plans from it", () =>
        {
            // A tick runs between passes: one due in a long pass comes when the pass ends, however long after the last.
            Fleet fleet = Planned(Open, [0, 10]);
            AcceptBalancer giver = fleet.Balancer[0];
            long late = Now + (2 * Reactor.TickMs) + 100;
            fleet.Card[1].LastTickMs = late;   // the other ticked meanwhile
            giver.Tick(Sample(late, live: 10, cpuNs: (late - Now) * 900_000), late);   // 90% of the time on a CPU
            Assert.True(fleet.Card[0].BusyPercent == 90 && fleet.Card[0].LastTickMs == late && HandsOn(giver),
                $"it read {fleet.Card[0].BusyPercent}% at {fleet.Card[0].LastTickMs - Now} ms, and hands sockets on: {HandsOn(giver)}");
        });

        runner.Test("accept balance: a schedstat file reads as the time on a CPU and waiting for one, anything else as unread", () =>
        {
            Assert.True(Native.TryParseSchedStat("6534529 2910 2\n"u8, out long cpuNs, out long cpuWaitNs) && cpuNs == 6534529 && cpuWaitNs == 2910,
                $"read {cpuNs} and {cpuWaitNs}");
            foreach (string text in new[] { "", "\n", "6534529", "6534529 ", "6534529 2910", "x 2910 2\n", "6534529 x 2\n" })
            {
                Assert.True(!Native.TryParseSchedStat(System.Text.Encoding.ASCII.GetBytes(text), out _, out _), $"\"{text}\" was read");
            }
        });

        runner.Test("accept balance: a fleet is the reactors of one config; one that leaves it leaves the one restarted in its place", () =>
        {
            var tcp = new TcpOptions { AcceptBalance = Open };
            var one = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = tcp };
            Reactor a = new(0, one), b = new(1, one), other = new(0, one with { });
            JoinAcceptFleet(a);
            JoinAcceptFleet(b);
            JoinAcceptFleet(other);
            Assert.True(ReferenceEquals(SlotsOf(a), SlotsOf(b)) && !ReferenceEquals(SlotsOf(a), SlotsOf(other)),
                "the fleets are not the configs'");

            var restarted = new Reactor(0, one);
            JoinAcceptFleet(restarted);
            LeaveAcceptFleet(a);
            Assert.True(ReferenceEquals(SlotsOf(b)[0], CardOf(restarted)), "the reactor restarted in its place left with it");
            Assert.True(CardOf(a)!.Stopping && !CardOf(restarted)!.Stopping,
                "the card of the one that left takes sockets still, for a giver that read it just before, or the other's does not");
            LeaveAcceptFleet(restarted);
            Assert.True(SlotsOf(b)[0] is null, "it did not leave");
        });

        runner.Test("accept balance: a reactor that hands a socket on counts it on its way to the one it went to", () =>
        {
            Reactor[] fleet = Reactors(new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } }, [100, 0]);
            for (int i = 0; i < 3; i++)
            {
                Assert.True(ForwardAccept(fleet[0], -1, 8080), $"the socket {i + 1} was kept");
            }
            Assert.True(CardOf(fleet[1])!.PendingHandoffs == 3 && fleet[0].AcceptsForwarded == 3,
                $"{CardOf(fleet[1])!.PendingHandoffs} counted on their way of {fleet[0].AcceptsForwarded} handed on");
        });

        runner.Test("accept balance: at its tick a reactor plans without the readings its own clock finds overdue", () =>
        {
            // LighterByPercent 0: however busy it reads itself, the one at 0 is a taker whenever it counts.
            var config = new ServerConfig { ReactorCount = 3, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open with { LighterByPercent = 0 } } };
            Reactor[] fleet = Reactors(config, [90, 0, 50]);
            long lastTick = CardOf(fleet[1])!.LastTickMs;
            fleet[0].NowMs = lastTick + (2 * Reactor.TickMs) + 1;   // its loop's clock: the others are stuck
            ReadLoad(fleet[0]);
            Assert.True(BalancerOf(fleet[0])!.Draw(lastTick) is null, "it planned from readings its own clock found overdue");

            fleet[0].NowMs = lastTick + Reactor.TickMs;   // a tick late is no more than a busy pass
            ReadLoad(fleet[0]);
            Assert.True(BalancerOf(fleet[0])!.Draw(lastTick) is not null, "control: it planned without readings a tick old");
        });

        runner.Test("accept balance: at an accept a reactor passes over one whose reading its own clock finds overdue", () =>
        {
            Reactor[] fleet = Reactors(new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } }, [100, 0]);
            long lastTick = CardOf(fleet[1])!.LastTickMs;
            fleet[0].NowMs = lastTick + (2 * Reactor.TickMs) + 1;   // its loop's clock: the other is stuck since it planned
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to one its own clock found stuck");
            fleet[0].NowMs = lastTick + Reactor.TickMs;
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "control: it kept a socket for one a tick late");
        });

        runner.Test("accept balance: a socket handed to a reactor that stops is closed there, and counts as on its way no more", () =>
        {
            var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } };
            Reactor[] fleet = Reactors(config, [100, 0]);
            int fd = Native.eventfd(0, 0);   // as good as a socket here
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            Assert.Equal(1, CardOf(fleet[1])!.PendingHandoffs);
            fleet[1].Stop();
            DrainPostQ(fleet[1]);   // as its loop would: one that comes once the stop has begun is closed
            Assert.True(CardOf(fleet[1])!.PendingHandoffs == 0 && new FileInfo($"/proc/self/fd/{fd}").LinkTarget is null,
                $"{CardOf(fleet[1])!.PendingHandoffs} still on its way to the reactor that closed it as it stopped");

            fleet = Reactors(config with { }, [100, 0]);
            PostsClosedOf(fleet[1]) = true;   // its teardown over: the post closes it there and then
            fd = Native.eventfd(0, 0);
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            Assert.True(CardOf(fleet[1])!.PendingHandoffs == 0 && new FileInfo($"/proc/self/fd/{fd}").LinkTarget is null,
                $"{CardOf(fleet[1])!.PendingHandoffs} still on its way to the reactor that closed it");
        });

        runner.Test("accept balance: a reactor that is stopped is handed nothing from then on, its loop started or not", () =>
        {
            var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } };
            Reactor[] fleet = Reactors(config, [100, 0]);
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "control: it kept a socket the other had room for");
            fleet[1].Stop();
            for (int i = 0; i < 20; i++)
            {
                Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to a reactor that was stopped");
            }

            var early = new Reactor(1, config with { });   // stopped before it ran, then it joins as its loop would start
            early.Stop();
            JoinAcceptFleet(early);
            Assert.True(CardOf(early)!.Stopping, "a reactor stopped before its loop joined as one that takes sockets");
        });

        runner.Test("accept balance: in incremental mode a socket goes only to a reactor with a group id left", () =>
        {
            var config = new ServerConfig
            {
                ReactorCount = 2, Udp = null, Incremental = new IncrementalOptions(), Tcp = new TcpOptions { AcceptBalance = Open },
            };
            Reactor[] fleet = Reactors(config, [100, 0]);
            CardOf(fleet[1])!.FreeGroupIdsAtLastTick = 1;
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "it kept a socket the other had room for");
            CardOf(fleet[1])!.FreeGroupIdsAtLastTick = 0;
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
            Assert.Equal(32, CardOf(reactor)!.FreeGroupIdsAtLastTick);
        });

        // Told it isn't stopping, the busy one posts the socket after its teardown has drained the queue for the last time.
        runner.Test("accept balance: a socket handed to a reactor whose teardown is over by the time it is posted is closed", () =>
        {
            Reactor[] fleet = Reactors(new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { AcceptBalance = Open } }, [100, 0]);
            PostsClosedOf(fleet[1]) = true;
            int fd = Native.eventfd(0, 0);   // as good as a socket here
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            Assert.True(new FileInfo($"/proc/self/fd/{fd}").LinkTarget is null, "it was left open");
        });

        runner.Test("accept balance: what a reactor's card shares with the others lies 128 bytes from any other object", () =>
        {
            // Measured on a card as allocated: its size, and where its fields are from where the object starts, 16 bytes
            // before its first field's place (its header, then its method table pointer).
            _ = new LoadCard(null, false);
            long before = GC.GetAllocatedBytesForCurrentThread();
            var card = new LoadCard(null, false);
            long size = GC.GetAllocatedBytesForCurrentThread() - before;
            ref byte data = ref Unsafe.As<RawData>(card).Data;
#pragma warning disable CS0420   // a ref to Stopping, only for its address
            foreach ((string name, long at, int length) in new (string, long, int)[]
            {
                ("Owner", Unsafe.ByteOffset(ref data, ref Unsafe.As<Reactor?, byte>(ref Unsafe.AsRef(in card.Owner))), 8),
                ("LastTickMs", Unsafe.ByteOffset(ref data, ref Unsafe.As<long, byte>(ref card.LastTickMs)), 8),
                ("BusyPercent", Unsafe.ByteOffset(ref data, ref Unsafe.As<int, byte>(ref card.BusyPercent)), 4),
                ("ConnectionsAtLastTick", Unsafe.ByteOffset(ref data, ref Unsafe.As<int, byte>(ref card.ConnectionsAtLastTick)), 4),
                ("AvgEndedPerTickX256", Unsafe.ByteOffset(ref data, ref Unsafe.As<int, byte>(ref card.AvgEndedPerTickX256)), 4),
                ("FreeGroupIdsAtLastTick", Unsafe.ByteOffset(ref data, ref Unsafe.As<int, byte>(ref card.FreeGroupIdsAtLastTick)), 4),
                ("SpareBuffersAtLastTick", Unsafe.ByteOffset(ref data, ref Unsafe.As<int, byte>(ref card.SpareBuffersAtLastTick)), 4),
                ("StartedTotalAtLastTick", Unsafe.ByteOffset(ref data, ref Unsafe.As<int, byte>(ref card.StartedTotalAtLastTick)), 4),
                ("StartedTotal", Unsafe.ByteOffset(ref data, ref Unsafe.As<int, byte>(ref card.StartedTotal)), 4),
                ("PendingHandoffs", Unsafe.ByteOffset(ref data, ref Unsafe.As<int, byte>(ref card.PendingHandoffs)), 4),
                ("Stopping", Unsafe.ByteOffset(ref data, ref Unsafe.As<bool, byte>(ref card.Stopping)), 1),
                ("Incremental", Unsafe.ByteOffset(ref data, ref Unsafe.As<bool, byte>(ref Unsafe.AsRef(in card.Incremental))), 1),
            })
#pragma warning restore CS0420
            {
                long from = 16 + at, to = from + length;
                Assert.True(from >= 128 && size - to >= 128 && to <= 128 + 64,
                    $"{name} lies {from} to {to} bytes into a card of {size}: closer than 128 bytes to another object, or outside the 64 shared");
            }
        });
    }

    // Cards of one fleet, each with a balancer and a seed of its own, joined at Now and read then: these loads, these
    // connections, a group id left, and no limit by buffers, as with no ring to count. Each balancer planned from them.
    private static Fleet Planned(AcceptBalanceOptions options, int[] loads, int[]? live = null, bool incremental = false)
    {
        var slots = new LoadCard?[loads.Length];
        var cards = new LoadCard[loads.Length];
        var balancers = new AcceptBalancer[loads.Length];
        for (int i = 0; i < loads.Length; i++)
        {
            cards[i] = new LoadCard(null, incremental);
            balancers[i] = new AcceptBalancer(options, slots, cards[i], Reactor.TickMs, seed: (ulong)i + 1);
            balancers[i].Join(Sample(Now, live: 0) with { FreeGroupIds = 1 });
            cards[i].BusyPercent = loads[i];
            cards[i].ConnectionsAtLastTick = live?[i] ?? 10;
            slots[i] = cards[i];
        }
        foreach (AcceptBalancer balancer in balancers)
        {
            balancer.Plan(Now, Now);
        }
        return new Fleet(slots, cards, balancers);
    }

    // The slots the balancers read, which a reactor that leaves empties, the cards in them, and a balancer on each.
    private sealed record Fleet(LoadCard?[] Slots, LoadCard[] Card, AcceptBalancer[] Balancer)
    {
        public int IndexOf(LoadCard? card) => card is null ? -1 : Array.IndexOf(Card, card);

        public string Name(LoadCard? card) => card is null ? "nobody" : IndexOf(card).ToString();
    }

    // As its reactor gives: it hands sockets on, and the next one would go.
    private static bool HandsOn(AcceptBalancer balancer) => balancer.Giving && balancer.Draw(Now) is not null;

    // A reading's sample at that time, with that many connections, after that much of its thread's time on a CPU and
    // waiting for one, and of its loop's in the wait: by default all of its time on no CPU, so that it reads busy for its
    // time on a CPU alone.
    private static LoadSample Sample(long atMs, int live, long cpuNs = 0, long cpuWaitNs = 0, long? loopWaitNs = null)
        => new(atMs, atMs * 1_000_000, cpuNs, cpuWaitNs, loopWaitNs ?? (atMs * 1_000_000) - cpuNs - cpuWaitNs, live,
            FreeGroupIds: 0, RingHeadKnown: false, RingTail: 0, RingHead: 0, RingEntries: 0);

    // This thread on a CPU for that long, out of the reactor's wait, or in it, put on its count as the wait would.
    private static void SpinFor(int ms)
    {
        long until = Native.MonotonicNs + (ms * 1_000_000L);
        while (Native.MonotonicNs < until)
        {
            Thread.SpinWait(20);
        }
    }

    private static void SpinInWait(Reactor reactor, int ms)
    {
        long from = Native.MonotonicNs;
        SpinFor(ms);
        LoopWaitNsOf(reactor) += Native.MonotonicNs - from;
    }

    // A thread spinning on one CPU from when it is made, once it has been seen to spin, until it is disposed.
    private sealed class Spinner : IDisposable
    {
        private readonly Thread _thread;
        private volatile bool _over;
        private long _spins;

        public Spinner(int cpu)
        {
            var started = new ManualResetEventSlim();
            _thread = new Thread(() =>
            {
                try
                {
                    PinTo(cpu);
                }
                catch (SkipException)
                {
                    // Unpinned, it spins elsewhere, and the test finds the reactor hardly waited for its CPU.
                }
                started.Set();
                while (!_over)
                {
                    Thread.SpinWait(20);
                    Volatile.Write(ref _spins, _spins + 1);
                }
            }) { IsBackground = true, Name = "test-spinner" };
            _thread.Start();
            started.Wait();
            SpinWait.SpinUntil(() => Volatile.Read(ref _spins) >= 10_000, 1_000);
        }

        public void Dispose()
        {
            _over = true;
            _thread.Join();
        }
    }

    // The calling thread, on that CPU alone.
    private static void PinTo(int cpu)
    {
        var mask = new ulong[16];
        mask[cpu / 64] = 1UL << (cpu % 64);
        if (sched_setaffinity(0, mask.Length * sizeof(ulong), mask) != 0)
        {
            throw new SkipException($"a thread could not be pinned to CPU {cpu}: errno {Marshal.GetLastPInvokeError()}");
        }
    }

    // The lowest-numbered CPU this thread may run on.
    private static int FirstAllowedCpu()
    {
        var mask = new ulong[16];
        if (sched_getaffinity(0, mask.Length * sizeof(ulong), mask) != 0)
        {
            throw new SkipException($"this thread's CPUs could not be read: errno {Marshal.GetLastPInvokeError()}");
        }
        for (int cpu = 0; cpu < mask.Length * 64; cpu++)
        {
            if ((mask[cpu / 64] & (1UL << (cpu % 64))) != 0)
            {
                return cpu;
            }
        }
        throw new SkipException("this thread may run on no CPU");
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int sched_setaffinity(int pid, nint size, ulong[] mask);

    [DllImport("libc", SetLastError = true)]
    private static extern int sched_getaffinity(int pid, nint size, ulong[] mask);

    // Reactors of one config, joined, that read these loads just now with the 10 connections each has, each planned from
    // them.
    private static Reactor[] Reactors(ServerConfig config, int[] loads)
    {
        Reactor[] fleet = loads.Select((_, i) => new Reactor(i, config)).ToArray();
        foreach (Reactor reactor in fleet)
        {
            JoinAcceptFleet(reactor);
        }
        long now = Native.MonotonicMs;
        for (int i = 0; i < loads.Length; i++)
        {
            LoadCard card = CardOf(fleet[i])!;
            card.BusyPercent = loads[i];
            card.LastTickMs = now;
            card.ConnectionsAtLastTick = SlotsUsedOf(fleet[i]) = 10;   // its live connections are its slots in use
            card.FreeGroupIdsAtLastTick = 1;   // its spare buffers are no limit, as it joined with no ring
            fleet[i].NowMs = now;
        }
        foreach (Reactor reactor in fleet)
        {
            BalancerOf(reactor)!.Plan(now, now);
        }
        return fleet;
    }

    private static LoadCard?[] SlotsOf(Reactor reactor) => BalancerOf(reactor)!.Fleet;

    private sealed class RawData
    {
        public byte Data;
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "JoinAcceptFleet")]
    private static extern void JoinAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "InitIncremental")]
    private static extern void InitIncremental(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "LeaveAcceptFleet")]
    private static extern void LeaveAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ForwardAccept")]
    private static extern bool ForwardAccept(Reactor reactor, int fd, ushort port);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ReadLoad")]
    private static extern void ReadLoad(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_balancer")]
    private static extern ref AcceptBalancer? BalancerOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_loadCard")]
    private static extern ref LoadCard? CardOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_loopWaitNs")]
    private static extern ref long LoopWaitNsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_schedStatFd")]
    private static extern ref int SchedStatFdOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainPostQ")]
    private static extern void DrainPostQ(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_postsClosed")]
    private static extern ref bool PostsClosedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slotsUsed")]
    private static extern ref int SlotsUsedOf(Reactor reactor);
}
