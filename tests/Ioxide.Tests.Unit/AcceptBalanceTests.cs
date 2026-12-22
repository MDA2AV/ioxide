using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Which reactor a socket goes to (<see cref="TcpOptions.AcceptBalance"/>): the one that accepted it, or the less behind of the
/// two it looks at. On reactors that never run, with the backlogs set by hand.
/// </summary>
internal static class AcceptBalanceTests
{
    public static void Register(Runner runner)
    {
        runner.Test("accept balance: off by default, and for a reactor alone, or numbered out of its fleet", () =>
        {
            Assert.True(!new TcpOptions().AcceptBalance, "on by default");
            foreach ((ServerConfig config, int id) in new[] { (Config(2, on: false), 0), (Config(1), 0), (Config(2), 2) })
            {
                var reactor = new Reactor(id, config);
                JoinAcceptFleet(reactor);
                Assert.True(FleetOf(reactor) is null, "it joined a fleet");
            }
        });

        runner.Test("accept balance: a socket goes to the other reactor if that one, with the socket, is at most half as far behind", () =>
        {
            foreach ((int mine, int others, bool goes) in new[]
            {
                (1, 0, false),   // the socket is all there is to do here
                (2, 0, true), (3, 1, false), (4, 1, true), (20, 9, true), (20, 10, false), (0, 0, false), (5, 40, false),
            })
            {
                Reactor[] fleet = Fleet(mine, others);
                Assert.True(ForwardAccept(fleet[0], -1, 8080) == goes, $"{mine} against {others}: it {(goes ? "stayed" : "went")}");
                int moved = goes ? 1 : 0;
                Assert.True(BacklogOf(fleet[0]) == mine - moved && BacklogOf(fleet[1]) == others + moved && fleet[0].AcceptsForwarded == moved,
                    $"{mine} against {others}: {BacklogOf(fleet[0])} and {BacklogOf(fleet[1])} after it, {fleet[0].AcceptsForwarded} handed on");
            }
        });

        runner.Test("accept balance: a burst is shared out, as each socket handed on counts where it went", () =>
        {
            Reactor[] fleet = Fleet(300, 0, 0, 0);
            for (int i = 0; i < 300; i++)
            {
                ForwardAccept(fleet[0], -1, 8080);
            }
            int[] took = [.. fleet.Select(reactor => BacklogOf(reactor))];
            Assert.True(took.Sum() == 300 && took.Skip(1).All(n => n is >= 40 and <= 80), $"of 300 sockets: {string.Join(", ", took)}");
        });

        runner.Test("accept balance: a reactor looks at two others an accept, each in turn, and hands the socket to the less behind of them", () =>
        {
            for (int id = 0; id < 5; id++)
            {
                Reactor[] fleet = Fleet(0, 0, 0, 0, 0);
                int[] others = [.. Enumerable.Range(1, 4).Select(step => (id + step) % 5)];
                for (int look = 0; look < 12; look += 2)
                {
                    (int one, int two) = (others[look % 4], others[(look + 1) % 4]);
                    foreach (Reactor reactor in fleet)
                    {
                        BacklogOf(reactor) = 0;   // the two it doesn't look at would be better still
                    }
                    BacklogOf(fleet[id]) = 1_000;
                    (BacklogOf(fleet[one]), BacklogOf(fleet[two])) = look % 3 == 0 ? (3, 5) : (5, 3);
                    int less = look % 3 == 0 ? one : two;
                    Assert.True(ForwardAccept(fleet[id], -1, 8080) && BacklogOf(fleet[less]) == 4,
                        $"reactor {id}'s accept {look / 2 + 1} did not go to {less}: {string.Join(", ", fleet.Select(reactor => BacklogOf(reactor)))}");
                }
            }
        });

        runner.Test("accept balance: of the two it looks at, one that isn't running is passed over", () =>
        {
            Reactor[] fleet = Fleet(1_000, 0, 0);
            LeaveAcceptFleet(fleet[1]);
            for (int i = 1; i <= 4; i++)
            {
                Assert.True(ForwardAccept(fleet[0], -1, 8080) && BacklogOf(fleet[2]) == i, "it did not go to the one that runs");
            }
        });

        runner.Test("accept balance: a reactor with no room is handed nothing, and hands what it accepts to one with room", () =>
        {
            Reactor[] fleet = Fleet(1_000, NoRoom);
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to one with no room");
            Assert.True(ForwardAccept(fleet[1], -1, 8080), "one with no room kept a socket the other had room for");
            fleet = Fleet(NoRoom, NoRoom);
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "with no room anywhere, it did not keep its socket");
        });

        runner.Test("accept balance: a reactor's backlog is what its pass found ready, and ten a millisecond its passes ran", () =>
        {
            Reactor reactor = Fleet(0, 0)[0];
            PassMsOf(reactor) = 0;
            PublishBacklog(reactor, 3);
            Assert.Equal(3, BacklogOf(reactor));
            PassMsOf(reactor) = 12;
            PublishBacklog(reactor, 3);
            Assert.Equal(3 + 10 * 12, BacklogOf(reactor));
        });

        runner.Test("accept balance: the longer a reactor's pass has run, the further behind it is, by ten a millisecond", () =>
        {
            Reactor[] fleet = Fleet(1_000, 0);
            fleet[1].NowMs = Native.MonotonicMs;
            PublishBacklog(fleet[1], 7);
            Assert.Equal(7 + 10 * 0, BacklogAt(fleet[1], fleet[1].NowMs));
            Assert.Equal(7 + 10 * 30, BacklogAt(fleet[1], fleet[1].NowMs + 30));
            Assert.Equal(7, BacklogAt(fleet[1], fleet[1].NowMs - 1));   // a pass that began after the other read the clock

            PassStartMsOf(fleet[1]) = Native.MonotonicMs - 10_000;
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to a reactor held up for ten seconds");
            PassStartMsOf(fleet[1]) = long.MaxValue;
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "it kept a socket the other, which waits, had room for");
        });

        runner.Test("accept balance: no room on the shared ring while a recv waits for a buffer, nor in incremental mode with no group id left", () =>
        {
            Reactor shared = Fleet(0, 0)[0];
            StarvedOf(shared).Add(0);
            PublishBacklog(shared, 1);
            Assert.Equal(NoRoom, BacklogOf(shared));
            StarvedOf(shared).Clear();
            PublishBacklog(shared, 1);
            Assert.Equal(1, BacklogOf(shared));

            Reactor own = IncrementalFleet()[0];
            FreeGidsOf(own) = new Stack<ushort>([1]);
            StarvedOf(own).Add(0);   // a connection out of its own ring's buffers takes none from the others
            PublishBacklog(own, 1);
            Assert.Equal(1, BacklogOf(own));
            FreeGidsOf(own)!.Pop();
            PublishBacklog(own, 1);
            Assert.Equal(NoRoom, BacklogOf(own));
        });

        runner.Test("accept balance: a socket that finds the last group id gone goes back to the reactor that accepted it, and stays there", () =>
        {
            Reactor[] fleet = IncrementalFleet();
            BacklogOf(fleet[0]) = 1_000;
            int fd = Native.eventfd(0, 0);   // as good as a socket here
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            DrainPostQ(fleet[1]);
            Assert.True(!Closed(fd), "the full reactor closed it");

            // Not run, neither can start a connection: that the first has it shows as it stops.
            fleet[1].Stop();
            DrainPostQ(fleet[1]);
            Assert.True(!Closed(fd), "the full reactor kept it");
            fleet[0].Stop();
            DrainPostQ(fleet[0]);
            Assert.True(Closed(fd), "it did not come back");
        });

        runner.Test("accept balance: a fleet is the reactors of one config; one that leaves it leaves the one restarted in its place", () =>
        {
            ServerConfig one = Config(2);
            Reactor a = new(0, one), b = new(1, one), other = new(0, one with { });
            JoinAcceptFleet(a);
            JoinAcceptFleet(b);
            JoinAcceptFleet(other);
            Assert.True(ReferenceEquals(FleetOf(a), FleetOf(b)) && !ReferenceEquals(FleetOf(a), FleetOf(other)), "the fleets are not the configs'");

            var restarted = new Reactor(0, one);
            JoinAcceptFleet(restarted);
            LeaveAcceptFleet(a);
            Assert.True(ReferenceEquals(FleetOf(b)![0], restarted), "the reactor restarted in its place left with it");
            LeaveAcceptFleet(restarted);
            Assert.True(FleetOf(b)![0] is null, "it did not leave");
            BacklogOf(b) = 1_000;
            Assert.True(!ForwardAccept(b, -1, 8080), "it handed a socket to nobody");
        });

        runner.Test("accept balance: a reactor that is stopped is handed nothing from then on, its loop started or not", () =>
        {
            Reactor[] fleet = Fleet(1_000, 0);
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "control: it kept a socket the other had room for");
            fleet[1].Stop();
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to a reactor that was stopped");
            PublishBacklog(fleet[1], 0);   // the pass it stops in
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "a pass of a reactor that stops makes room on it");
        });

        runner.Test("accept balance: a socket handed to a reactor that stops is closed there, by its loop or once its teardown is over", () =>
        {
            Reactor[] fleet = Fleet(1_000, 0);
            int fd = Native.eventfd(0, 0);   // as good as a socket here
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            fleet[1].Stop();
            DrainPostQ(fleet[1]);
            Assert.True(Closed(fd), "the reactor that stops left it open");

            fleet = Fleet(1_000, 0);
            PostsClosedOf(fleet[1]) = true;   // the one that handed it on looked at it just before
            fd = Native.eventfd(0, 0);
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            Assert.True(Closed(fd), "the reactor that has stopped left it open");
        });

    }

    private const int NoRoom = int.MaxValue / 2;

    private static ServerConfig Config(int reactors, bool on = true)
        => new() { ReactorCount = reactors, Udp = null, Tcp = new TcpOptions { AcceptBalance = on } };

    // The reactors of one config, joined, each this far behind.
    private static Reactor[] Fleet(params int[] backlogs)
    {
        ServerConfig config = Config(backlogs.Length);
        Reactor[] fleet = [.. backlogs.Select((_, i) => new Reactor(i, config))];
        for (int i = 0; i < fleet.Length; i++)
        {
            JoinAcceptFleet(fleet[i]);
            BacklogOf(fleet[i]) = backlogs[i];
        }
        return fleet;
    }

    // Two in incremental mode, with no group id left.
    private static Reactor[] IncrementalFleet()
    {
        ServerConfig config = Config(2) with { Incremental = new IncrementalOptions() };
        Reactor[] fleet = [new(0, config), new(1, config)];
        foreach (Reactor reactor in fleet)
        {
            FreeGidsOf(reactor) = new Stack<ushort>();
            JoinAcceptFleet(reactor);
        }
        return fleet;
    }

    private static bool Closed(int fd) => new FileInfo($"/proc/self/fd/{fd}").LinkTarget is null;

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "JoinAcceptFleet")]
    private static extern void JoinAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "LeaveAcceptFleet")]
    private static extern void LeaveAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ForwardAccept")]
    private static extern bool ForwardAccept(Reactor reactor, int fd, ushort port);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "PublishBacklog")]
    private static extern void PublishBacklog(Reactor reactor, uint ready);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainPostQ")]
    private static extern void DrainPostQ(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "BacklogAt")]
    private static extern long BacklogAt(Reactor reactor, long nowMs);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_acceptFleet")]
    private static extern ref Reactor?[]? FleetOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_backlog")]
    private static extern ref int BacklogOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_passStartMs")]
    private static extern ref long PassStartMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_passMs")]
    private static extern ref int PassMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvStarved")]
    private static extern ref List<ulong> StarvedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeGids")]
    private static extern ref Stack<ushort>? FreeGidsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_postsClosed")]
    private static extern ref bool PostsClosedOf(Reactor reactor);
}
