using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Which of two reactors a socket goes to (<see cref="TcpOptions.AcceptBalance"/>): the one that accepted it, or the other
/// it looks at. On reactors that never run, with the backlogs put on their cards by hand.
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
                Assert.True(CardOf(reactor) is null, "it joined a fleet");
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
            int[] took = [.. fleet.Select(BacklogOf)];
            Assert.True(took.Sum() == 300 && took.Skip(1).All(n => n is >= 40 and <= 80), $"of 300 sockets: {string.Join(", ", took)}");
        });

        runner.Test("accept balance: a reactor looks at each of the others in turn, one an accept, and never at itself", () =>
        {
            for (int id = 0; id < 4; id++)
            {
                Reactor[] fleet = Fleet(0, 0, 0, 0);
                Card(fleet[id]).Backlog = 1_000_000;
                for (int turn = 1; turn <= 9; turn++)
                {
                    int next = (id + 1 + (turn - 1) % 3) % 4, before = BacklogOf(fleet[next]);
                    Assert.True(ForwardAccept(fleet[id], -1, 8080) && BacklogOf(fleet[next]) == before + 1,
                        $"reactor {id}'s accept {turn} did not go to {next}");
                }
            }
        });

        runner.Test("accept balance: a reactor with no room is handed nothing, and hands what it accepts to one with room", () =>
        {
            Reactor[] fleet = Fleet(1_000, LoadCard.NoRoom);
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to one with no room");
            Assert.True(ForwardAccept(fleet[1], -1, 8080), "one with no room kept a socket the other had room for");
            fleet = Fleet(LoadCard.NoRoom, LoadCard.NoRoom);
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "with no room anywhere, it did not keep its socket");
        });

        runner.Test("accept balance: a reactor's backlog is what its pass found ready, and a point a millisecond the pass before ran", () =>
        {
            Reactor reactor = Fleet(0, 0)[0];
            LastPassMsOf(reactor) = 0;
            PublishBacklog(reactor, 3);
            Assert.Equal(3, BacklogOf(reactor));
            LastPassMsOf(reactor) = 12;
            PublishBacklog(reactor, 3);
            Assert.Equal(15, BacklogOf(reactor));
        });

        runner.Test("accept balance: no room on the shared ring while a recv waits for a buffer, nor in incremental mode with an eighth of the group ids left", () =>
        {
            Reactor shared = Fleet(0, 0)[0];
            StarvedOf(shared).Add(0);
            PublishBacklog(shared, 1);
            Assert.Equal(LoadCard.NoRoom, BacklogOf(shared));
            StarvedOf(shared).Clear();
            PublishBacklog(shared, 1);
            Assert.Equal(1, BacklogOf(shared));

            var own = new Reactor(0, Config(2) with { Incremental = new IncrementalOptions { MaxConnections = 32 } });
            FreeGidsOf(own) = new Stack<ushort>([1, 2, 3, 4, 5]);
            StarvedOf(own).Add(0);   // a connection out of its own ring's buffers takes none from the others
            PublishBacklog(own, 1);
            Assert.Equal(1, BacklogOf(own));
            FreeGidsOf(own)!.Pop();
            PublishBacklog(own, 1);
            Assert.Equal(LoadCard.NoRoom, BacklogOf(own));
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
            Assert.True(ReferenceEquals(FleetOf(b)[0], CardOf(restarted)), "the reactor restarted in its place left with it");
            LeaveAcceptFleet(restarted);
            Assert.True(FleetOf(b)[0] is null, "it did not leave");
            Card(b).Backlog = 1_000;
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
            PostsClosedOf(fleet[1]) = true;   // the one that handed it on read its card just before
            fd = Native.eventfd(0, 0);
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            Assert.True(Closed(fd), "the reactor that has stopped left it open");
        });

        runner.Test("accept balance: what a reactor's card shares with the others lies 128 bytes from any other object", () =>
        {
            // Measured on a card as allocated: its size, and where its fields are from where the object starts, 16 bytes
            // before its first field's place (its header, then its method table pointer).
            _ = new LoadCard(null);
            long before = GC.GetAllocatedBytesForCurrentThread();
            var card = new LoadCard(null);
            long size = GC.GetAllocatedBytesForCurrentThread() - before;
            ref byte data = ref Unsafe.As<RawData>(card).Data;
            foreach ((string name, long at, int length) in new (string, long, int)[]
            {
                ("Owner", Unsafe.ByteOffset(ref data, ref Unsafe.As<Reactor?, byte>(ref Unsafe.AsRef(in card.Owner))), 8),
                ("Backlog", Unsafe.ByteOffset(ref data, ref Unsafe.As<int, byte>(ref card.Backlog)), 4),
            })
            {
                long from = 16 + at, to = from + length;
                Assert.True(from >= 128 && size - to >= 128 && to <= 128 + 64,
                    $"{name} lies {from} to {to} bytes into a card of {size}: closer than 128 bytes to another object, or outside the 64 shared");
            }
        });
    }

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
            Card(fleet[i]).Backlog = backlogs[i];
        }
        return fleet;
    }

    private static LoadCard Card(Reactor reactor) => CardOf(reactor)!;

    private static int BacklogOf(Reactor reactor) => Card(reactor).Backlog;

    private static bool Closed(int fd) => new FileInfo($"/proc/self/fd/{fd}").LinkTarget is null;

    private sealed class RawData
    {
        public byte Data;
    }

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

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_loadCard")]
    private static extern ref LoadCard? CardOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_acceptFleet")]
    private static extern ref LoadCard?[] FleetOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lastPassMs")]
    private static extern ref int LastPassMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvStarved")]
    private static extern ref List<ulong> StarvedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeGids")]
    private static extern ref Stack<ushort>? FreeGidsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_postsClosed")]
    private static extern ref bool PostsClosedOf(Reactor reactor);
}
