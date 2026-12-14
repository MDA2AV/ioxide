using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Which reactor a busy one hands a socket it accepts to (<see cref="TcpOptions.BalanceAccepts"/>), on readings put there
/// by hand: the reactors never run.
/// </summary>
internal static class AcceptBalanceTests
{
    public static void Register(Runner runner)
    {
        runner.Test("accept balance: off by default, and for a reactor alone, or numbered out of its fleet", () =>
        {
            Assert.True(!new TcpOptions().BalanceAccepts, "on by default");
            foreach ((ServerConfig config, int id) in new[]
            {
                (new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions() }, 0),
                (new ServerConfig { ReactorCount = 1, Udp = null, Tcp = new TcpOptions { BalanceAccepts = true } }, 0),
                (new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { BalanceAccepts = true } }, 2),
            })
            {
                var reactor = new Reactor(id, config);
                JoinAcceptFleet(reactor);
                Assert.True(AcceptFleetOf(reactor).Length == 0, "it joined a fleet");
            }
        });

        runner.Test("accept balance: a reactor busy half its tick or more hands to the lighter of two others, if 10 points or more below it", () =>
        {
            foreach ((int[] loads, int? to) in new (int[], int?)[]
            {
                ([90, 80], 1),
                ([90, 81], null),
                ([50, 40], 1),
                ([49, 0], null),   // it has room of its own
                ([100, 0, 60], 1),
                ([100, 60, 0], 2),
                ([100, 95, 92], null),
            })
            {
                Reactor[] fleet = Fleet(loads);
                for (int i = 0; i < 20; i++)
                {
                    Reactor? picked = LessBusyPeer(fleet[0]);
                    Assert.True(to is { } peer ? ReferenceEquals(picked, fleet[peer]) : picked is null,
                        $"at [{string.Join(", ", loads)}] the first one picked {picked?.ShardIndex.ToString() ?? "nobody"}, not {to?.ToString() ?? "nobody"}");
                }
            }
        });

        runner.Test("accept balance: a busy reactor hands on the share of what it accepts it is busier by", () =>
        {
            foreach ((int[] loads, int low, int high) in new (int[], int, int)[] { ([100, 0], 2_000, 2_000), ([100, 50], 800, 1_200), ([90, 80], 120, 330) })
            {
                Reactor[] fleet = Fleet(loads);
                int handed = Enumerable.Range(0, 2_000).Count(_ => ForwardAccept(fleet[0], -1, 8080));
                Assert.True(handed >= low && handed <= high, $"at [{string.Join(", ", loads)}] {handed} of 2,000 were handed on");
            }
        });

        runner.Test("accept balance: nothing goes between reactors that are evenly busy", () =>
        {
            foreach (int[] loads in new[] { new[] { 80, 80, 80, 80 }, [100, 95, 91, 100], [60, 55, 51, 59] })
            {
                Reactor[] fleet = Fleet(loads);
                for (int i = 0; i < 200; i++)
                {
                    Reactor from = fleet[i % fleet.Length];
                    Assert.True(LessBusyPeer(from) is null, $"at [{string.Join(", ", loads)}] reactor {from.ShardIndex} handed a socket on");
                }
            }
        });

        runner.Test("accept balance: two others are picked at random: the idlest is handed the most, and one busier than both of the rest nothing", () =>
        {
            Reactor[] fleet = Fleet(100, 90, 60, 0);
            var picked = new int[4];
            for (int i = 0; i < 3_000; i++)
            {
                picked[LessBusyPeer(fleet[0])!.ShardIndex]++;
            }
            Assert.True(picked[1] == 0 && picked[3] > picked[2] && picked[2] > 0,
                $"of 3,000: {picked[1]} to the one at 90, {picked[2]} to the one at 60, {picked[3]} to the idle one");
        });

        runner.Test("accept balance: never to a reactor that is stopping, or whose tick is overdue, or that has left", () =>
        {
            Reactor[] fleet = Fleet(100, 0, 0, 0);
            StopRequestedOf(fleet[1]) = true;
            CpuReadAtOf(fleet[2]) = fleet[0].NowMs - (2 * Reactor.TickMs) - 1;   // stuck since
            LeaveAcceptFleet(fleet[3]);
            for (int i = 0; i < 50; i++)
            {
                Assert.True(LessBusyPeer(fleet[0]) is null, "a socket went to one that stops, is stuck, or has left");
            }

            CpuReadAtOf(fleet[2]) = fleet[0].NowMs - Reactor.TickMs;   // a tick late is no more than a busy pass
            Assert.True(SpinWait.SpinUntil(() => ReferenceEquals(LessBusyPeer(fleet[0]), fleet[2]), 1_000), "it was taken for stuck");
        });

        runner.Test("accept balance: a reactor reads the share of its last tick its thread was on a CPU", () =>
        {
            var config = new ServerConfig { ReactorCount = 2, Udp = null, Tcp = new TcpOptions { BalanceAccepts = true } };
            var reactor = new Reactor(0, config);
            JoinAcceptFleet(reactor);
            long until = Native.ThreadCpuNs + 100_000_000;
            while (Native.ThreadCpuNs < until)
            {
                Thread.SpinWait(100);   // on a CPU for 100 ms, however long that takes on a busy machine
            }
            ReadCpuPercent(reactor);
            int spun = CpuPercentOf(reactor);
            long spunAt = CpuReadAtOf(reactor);
            Thread.Sleep(200);
            ReadCpuPercent(reactor);
            int slept = CpuPercentOf(reactor);
            Assert.True(spun > 30 && slept < 10, $"{spun}% for a tick spent spinning, and {slept}% for one spent asleep");
            Assert.True(CpuReadAtOf(reactor) >= spunAt + 200, "the reading's time stood still");
        });

        runner.Test("accept balance: a fleet is the reactors of one config; one that leaves it leaves the one restarted in its place", () =>
        {
            var tcp = new TcpOptions { BalanceAccepts = true };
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
                ReactorCount = 2, Udp = null, Incremental = new IncrementalOptions(), Tcp = new TcpOptions { BalanceAccepts = true },
            };
            Reactor[] fleet = Fleet(config, 100, 0);
            FreeGidsOf(fleet[1]) = 1;
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "it kept a socket the other had room for");
            FreeGidsOf(fleet[1]) = 0;
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to one with no room for it");
            Assert.True(fleet[0].AcceptsForwarded == 1, "a socket it kept was counted as handed on");
        });

        // Told it isn't stopping, the busy one posts the socket after its teardown has drained the queue for the last time.
        runner.Test("accept balance: a socket handed to a reactor whose teardown is over by the time it is posted is closed", () =>
        {
            Reactor[] fleet = Fleet(100, 0);
            PostsClosedOf(fleet[1]) = true;
            int fd = Native.eventfd(0, 0);   // as good as a socket here
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            Assert.True(new FileInfo($"/proc/self/fd/{fd}").LinkTarget is null, "it was left open");
        });
    }

    // Reactors of one config, joined, that read these loads just now.
    private static Reactor[] Fleet(params int[] loads)
        => Fleet(new ServerConfig { ReactorCount = loads.Length, Udp = null, Tcp = new TcpOptions { BalanceAccepts = true } }, loads);

    private static Reactor[] Fleet(ServerConfig config, params int[] loads)
    {
        Reactor[] fleet = loads.Select((_, i) => new Reactor(i, config)).ToArray();
        long now = Native.MonotonicMs;
        for (int i = 0; i < loads.Length; i++)
        {
            JoinAcceptFleet(fleet[i]);
            CpuPercentOf(fleet[i]) = loads[i];
            CpuReadAtOf(fleet[i]) = now;
            fleet[i].NowMs = now;
        }
        return fleet;
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "JoinAcceptFleet")]
    private static extern void JoinAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "LeaveAcceptFleet")]
    private static extern void LeaveAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ReadCpuPercent")]
    private static extern void ReadCpuPercent(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "LessBusyPeer")]
    private static extern Reactor? LessBusyPeer(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ForwardAccept")]
    private static extern bool ForwardAccept(Reactor reactor, int fd, ushort port);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_acceptFleet")]
    private static extern ref Reactor?[] AcceptFleetOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_cpuPercent")]
    private static extern ref int CpuPercentOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_cpuReadAtMs")]
    private static extern ref long CpuReadAtOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_stopRequested")]
    private static extern ref bool StopRequestedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_postsClosed")]
    private static extern ref bool PostsClosedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_gidsLeftAtRead")]
    private static extern ref int FreeGidsOf(Reactor reactor);
}
