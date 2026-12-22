using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Which reactor a socket goes to (<see cref="TcpOptions.AcceptBalance"/>): the one that accepted it, or the other it looks at.
/// On reactors that never run, with the backlogs set by hand, but for the tests that use RunOne.
/// </summary>
internal static class AcceptBalanceTests
{
    public static void Register(Runner runner)
    {
        runner.Test("accept balance: off by default, and for a reactor alone, or numbered out of its fleet", () =>
        {
            Assert.True(!new TcpOptions().AcceptBalance, "on by default");
            foreach ((ServerConfig config, int id) in new[] { (Config(2, on: false), 0), (Config(1), 0), (Config(2), 2), (Config(2), -1) })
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
                Assert.Equal((goes ? 1L : 0, goes ? 1 : 2), (fleet[0].AcceptsForwarded, MayTakeOf(fleet[1])));
            }
        });

        runner.Test("accept balance: a reactor is handed as many sockets as it accepts itself, with two at most saved up", () =>
        {
            Reactor[] fleet = Fleet(1_000, 0);
            int Handed(int accepts) => Enumerable.Range(0, accepts).Count(_ => ForwardAccept(fleet[0], -1, 8080));
            Assert.Equal(2, Handed(10));
            Assert.True(!ForwardAccept(fleet[1], -1, 8080), "it handed one to a reactor further behind");
            Assert.Equal(1, Handed(10));
            for (int i = 0; i < 10; i++)
            {
                ForwardAccept(fleet[1], -1, 8080);
            }
            Assert.Equal(2, Handed(10));
        });

        runner.Test("accept balance: a reactor looks at one other an accept, each in turn, and never at itself", () =>
        {
            for (int id = 0; id < 4; id++)
            {
                Reactor[] fleet = Fleet(0, 0, 0, 0);
                BacklogOf(fleet[id]) = 1_000;
                for (int turn = 0; turn < 9; turn++)
                {
                    foreach (Reactor reactor in fleet)
                    {
                        MayTakeOf(reactor) = 2;
                    }
                    int next = (id + 1 + turn % 3) % 4;
                    Assert.True(ForwardAccept(fleet[id], -1, 8080) && fleet.All(reactor => MayTakeOf(reactor) == (reactor == fleet[next] ? 1 : 2)),
                        $"reactor {id}'s accept {turn + 1} did not go to {next}: {string.Join(", ", fleet.Select(reactor => MayTakeOf(reactor)))}");
                }
            }
        });

        runner.Test("accept balance: a reactor with no room is handed nothing, and hands all it accepts to one with room, whatever that one may take", () =>
        {
            Reactor[] fleet = Fleet(1_000, 0);
            StarvedOf(fleet[1]).Add(0);
            PublishBacklog(fleet[1], 0);
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to one with no room");
            BacklogOf(fleet[1]) = 0;   // it filled up in this pass: what it published at the start says it has room
            for (int i = 0; i < 5; i++)
            {
                Assert.True(ForwardAccept(fleet[1], -1, 8080), "one with no room kept a socket the other had room for");
            }

            StarvedOf(fleet[0]).Add(0);
            PublishBacklog(fleet[0], 0);
            Assert.True(!ForwardAccept(fleet[1], -1, 8080), "with no room anywhere, it did not keep its socket");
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


        runner.Test("accept balance: a socket handed on is served where it went, with the port it came in on", () =>
        {
            Reactor[] fleet = Fleet(1_000, 0);
            using Ring ring = Ring.Create(8);
            RingOf(fleet[1]) = ring;
            int port = 0;
            fleet[1].TcpHandle = conn =>
            {
                port = conn.ListenerPort;
                return Task.CompletedTask;
            };
            Assert.True(ForwardAccept(fleet[0], int.MaxValue, 4321), "it was not handed on");
            DrainPostQ(fleet[1]);
            Assert.Equal(4321, port);
        });

        runner.Test("accept balance: an accept the kernel ended is armed again, its last socket handed on or served here", () =>
        {
            foreach ((int mine, int submits) in new[] { (1_000, 1), (0, 2) })   // the accept, and served here the connection's recv
            {
                Reactor[] fleet = Fleet(mine, 0);
                fleet[0].TcpHandle = static _ => Task.CompletedTask;
                using Ring ring = Ring.Create(8);
                RingOf(fleet[0]) = ring;
                OnTcpAcceptCompletion(fleet[0], listenFd: -1, res: int.MaxValue, more: false);
                Assert.Equal((2L - submits, submits), (fleet[0].AcceptsForwarded, ring.SubmitAndWait(0)));
            }
        });

        runner.Test("accept balance: a socket that fails to start on the reactor it was handed to ends that reactor, as one it accepted would", () =>
        {
            Reactor[] fleet = IncrementalFleet();
            FreeGidsOf(fleet[1]) = null;   // as it never ran, which the start trips over
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "it was not handed on");
            Assert.Throws<NullReferenceException>(() => DrainPostQ(fleet[1]));   // out of the loop
        });

        runner.Test("accept balance: a reactor is in its fleet once its loop runs, not in OnStart, and out of it before OnFault and the teardown run", () =>
        {
            foreach (bool handled in new[] { true, false })
            {
                var seen = new List<string>();
                RunOne(reactor =>
                {
                    void Look(string when) => seen.Add($"{when} {FleetOf(reactor)?[0] is not null}");
                    Look("OnStart");
                    reactor.OnFault = handled ? (_, _) => Look("OnFault") : null;
                    reactor.AddStopper(() => Look("teardown"));
                    reactor.ScheduleOnReactor(_ => Look("loop"), null);
                    reactor.ScheduleOnReactor(StartAcceptedOf(null), null);   // no socket: it throws, which ends the loop
                });
                Assert.Equal($"OnStart False, loop True, {(handled ? "OnFault False, " : "")}teardown False", string.Join(", ", seen));
            }
        });

        runner.Test("accept balance: a reactor's loop publishes what a pass found ready, and when it began, before it deals with it; while it waits, no pass runs", () =>
        {
            int ready = 0;
            bool began = false, waits = false;
            RunOne(reactor => reactor.SubmitTimeout(1, new Completion(() =>
            {
                ready = BacklogOf(reactor) - 10 * PassMsOf(reactor);
                began = PassStartMsOf(reactor) == reactor.NowMs;
                new Thread(() =>
                {
                    waits = SpinWait.SpinUntil(() => Volatile.Read(ref PassStartMsOf(reactor)) == long.MaxValue, 5_000);
                    reactor.Stop();
                }) { IsBackground = true }.Start();
            })));
            Assert.Equal((1, true, true), (ready, began, waits));   // ready: the timeout alone
        });

        runner.Test("accept balance: a slow pass counts in the next one, and by half in the one after", () =>
        {
            int after = 0, later = 0;
            RunOne(reactor => reactor.SubmitTimeout(1, new Completion(() =>
            {
                Thread.Sleep(60);
                reactor.SubmitTimeout(1, new Completion(() =>
                {
                    after = PassMsOf(reactor);
                    reactor.SubmitTimeout(1, new Completion(() =>
                    {
                        later = PassMsOf(reactor);
                        reactor.Stop();
                    }));
                }));
            })));
            Assert.True(after >= 50 && later == after / 2, $"a pass of 60 ms counted {after} in the next one, then {later}");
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

    // The first reactor of a fleet of two, run alone until it stops or faults.
    private static void RunOne(Action<Reactor> onStart)
    {
        ServerConfig config = Config(2);
        var reactor = new Reactor(0, config with { Tcp = config.Tcp! with { Port = (ushort)TestServer.NextPort() } }) { OnStart = onStart };
        var thread = new Thread(() =>
        {
            try
            {
                reactor.Run();
            }
            catch (NullReferenceException)
            {
                // the fault, with no OnFault to take it
            }
        }) { IsBackground = true, Name = "accept-balance-one" };
        thread.Start();
        bool ended = thread.Join(10_000);
        reactor.Stop();
        Assert.True(ended, "it did not end");
    }

    private sealed class Completion(Action then) : IRingCompletion
    {
        public void Complete(int result) => then();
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

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnTcpAcceptCompletion")]
    private static extern void OnTcpAcceptCompletion(Reactor reactor, int listenFd, int res, bool more);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ring")]
    private static extern ref Ring RingOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.StaticField, Name = "StartAccepted")]
    private static extern ref Action<object?> StartAcceptedOf(Reactor? reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_mayTake")]
    private static extern ref int MayTakeOf(Reactor reactor);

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
