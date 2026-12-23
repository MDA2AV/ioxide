using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Which reactor a socket goes to (<see cref="TcpOptions.AcceptBalance"/>): the one that accepted it, or the other it looks at.
/// On reactors that never run, with how far behind they are set by hand, but for the tests that use RunOne.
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
                TcpSweep(reactor);   // in the loop a tick that throws is only logged
            }
        });

        runner.Test("accept balance: a socket goes to the other reactor if that one is at least 2 ms less behind", () =>
        {
            foreach ((int mine, int others, bool goes) in new[]
            {
                (0, 0, false), (1_999, 0, false), (2_000, 0, true), (9_999, 8_000, false), (10_000, 8_000, true), (8_000, 10_000, false),
            })
            {
                Reactor[] fleet = Fleet(mine, others);
                Assert.True(ForwardAccept(fleet[0], -1, 8080) == goes, $"{mine} us behind against {others}: it {(goes ? "stayed" : "went")}");
                Assert.Equal((goes ? 1L : 0, goes ? 1 : 0), (fleet[0].AcceptsForwarded, HandedLatelyOf(fleet[1])));
            }
        });

        runner.Test("accept balance: of those it was handed within three seconds a reactor has at most a sixteenth of its connections that are not quiet, and eight", () =>
        {
            Reactor[] fleet = Fleet(9_000, 0);
            for (int slot = 0; slot < 60; slot++)
            {
                FreeSlotsOf(fleet[1]).Push(slot);   // of connections that have ended: they count no more
            }
            foreach ((int connections, int quiet, int most) in new[] { (0, 0, 8), (15, 0, 8), (16, 0, 9), (1_600, 1_570, 9), (1_600, 800, 58), (1_600, 0, 108), (0, 0, 108) })
            {
                SlotsUsedOf(fleet[1]) = 60 + connections;
                QuietAtTickOf(fleet[1]) = quiet;
                for (int i = 0; i < 200; i++)
                {
                    ForwardAccept(fleet[0], -1, 8080);
                }
                Assert.Equal(most, HandedLatelyOf(fleet[1]));   // the last: the new ones stay so, whatever else has gone
            }
        });

        runner.Test("accept balance: quiet connections that are used again let a reactor be handed more only from its next tick on", () =>
        {
            Reactor[] fleet = Fleet(9_000, 0);
            SlotsUsedOf(fleet[1]) = 160;
            PublishQuiet(fleet[1], quiet: 160, handedOver: 0);
            foreach ((string when, bool tick, int most) in new[] { ("quiet", false, 8), ("used again", false, 8), ("at the next tick", true, 18) })
            {
                QuietOf(fleet[1]) = when == "quiet" ? 160 : 0;
                if (tick)
                {
                    PublishQuiet(fleet[1]);
                }
                for (int i = 0; i < 50; i++)
                {
                    ForwardAccept(fleet[0], -1, 8080);
                }
                Assert.Equal((when, most), (when, HandedLatelyOf(fleet[1])));
            }
        });

        runner.Test("accept balance: a reactor with an eighth more quiet connections than the average, and eight, is handed none, if as many of them were handed to it", () =>
        {
            // its quiet ones, how many of them it was handed, and those of the three others
            foreach ((int quiet, int handedOver, int others, bool full) in new[]
            {
                (10, 8, 0, true), (10, 7, 0, false), (9, 9, 0, false), (10, 10, 1, true), (10, 10, 2, false),   // 2 on average, then 3
                (278, 38, 682, true), (278, 37, 682, false), (277, 277, 683, false), (276, 276, 680, true),     // 240, and 239
                (250, 7, 500, false), (250, 250, 500, true),   // one of the others has none
            })
            {
                Reactor[] fleet = Fleet(9_000, 0, 0, 0);
                SlotsUsedOf(fleet[1]) = 2_000;
                (QuietAtTickOf(fleet[0]), QuietAtTickOf(fleet[1]), QuietAtTickOf(fleet[2])) = (others / 2, 5_000, others - others / 2);
                PublishQuiet(fleet[1], quiet, handedOver);
                Assert.Equal((quiet, handedOver, others, quiet, !full), (quiet, handedOver, others, QuietAtTickOf(fleet[1]), ForwardAccept(fleet[0], -1, 8080)));
            }
        });

        runner.Test("accept balance: the average is of the reactors that run", () =>
        {
            Reactor[] fleet = Fleet(9_000, 0, 0, 0);
            (QuietAtTickOf(fleet[2]), QuietAtTickOf(fleet[3])) = (30, 150);
            PublishQuiet(fleet[1], 60, 60);
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "with as many as the average it was handed none");
            LeaveAcceptFleet(fleet[3]);
            PublishQuiet(fleet[1], 60, 60);
            LookedAtOf(fleet[0]) = 0;   // at the first other again
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "with twice the average it was handed one");
            QuietAtTickOf(fleet[2]) = 90;
            PublishQuiet(fleet[1], 60, 60);
            LookedAtOf(fleet[0]) = 0;
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "with a fifth more than the average it was handed none");   // of three, not of four
            Array.Clear(FleetOf(fleet[1])!);
            PublishQuiet(fleet[1], 60, 60);   // with none it fails no less
        });

        runner.Test("accept balance: a reactor looks at one other an accept, each in turn, and never at itself", () =>
        {
            for (int id = 0; id < 4; id++)
            {
                Reactor[] fleet = Fleet(0, 0, 0, 0);
                BehindUsOf(fleet[id]) = 9_000;
                for (int turn = 0; turn < 9; turn++)
                {
                    foreach (Reactor reactor in fleet)
                    {
                        HandedLatelyOf(reactor) = 0;
                    }
                    int next = (id + 1 + turn % 3) % 4;
                    Assert.True(ForwardAccept(fleet[id], -1, 8080) && fleet.All(reactor => HandedLatelyOf(reactor) == (reactor == fleet[next] ? 1 : 0)),
                        $"reactor {id}'s accept {turn + 1} did not go to {next}: {string.Join(", ", fleet.Select(reactor => HandedLatelyOf(reactor)))}");
                }
            }
        });

        runner.Test("accept balance: a look that hands nothing on takes its turn too, at one as far behind and where there is none", () =>
        {
            Reactor[] fleet = Fleet(9_000, 9_000, 0, 0);
            LeaveAcceptFleet(fleet[2]);
            Assert.True(!ForwardAccept(fleet[0], -1, 8080) && !ForwardAccept(fleet[0], -1, 8080), "it handed a socket to one as far behind, or to nobody");
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "it never came to the one less behind");
        });

        runner.Test("accept balance: with every group id taken a reactor is handed nothing, and hands all it accepts to one with some left, however many that was handed", () =>
        {
            Reactor[] fleet = IncrementalFleet();
            FreeGidsOf(fleet[0])!.Push(1);
            BehindUsOf(fleet[0]) = 9_000;
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to one with no room");
            for (int i = 0; i < 10; i++)
            {
                Assert.True(ForwardAccept(fleet[1], -1, 8080), "one with no room kept a socket the other had room for");
            }

            FreeGidsOf(fleet[1])!.Push(1);
            Assert.True(!ForwardAccept(fleet[1], -1, 8080), "with room again, it handed a socket to one further behind");
            FreeGidsOf(fleet[1])!.Pop();
            FreeGidsOf(fleet[0])!.Pop();
            Assert.True(!ForwardAccept(fleet[1], -1, 8080), "with no room anywhere, it did not keep its socket");
        });

        runner.Test("accept balance: a reactor is as far behind as its passes ran, and 0.1 ms for each completion its pass found ready", () =>
        {
            Reactor reactor = Fleet(0, 0)[0];
            foreach ((uint ready, int passMs) in new[] { (3u, 0), (0u, 12), (3u, 12) })
            {
                PassMsOf(reactor) = passMs;
                PublishBehind(reactor, ready);
                Assert.Equal(100 * ready + 1000 * passMs, BehindUsOf(reactor));
            }
        });

        runner.Test("accept balance: the longer a reactor's pass has run, the further behind it is", () =>
        {
            Reactor[] fleet = Fleet(9_000, 0);
            fleet[1].NowMs = Native.MonotonicMs;
            PublishBehind(fleet[1], 7);
            Assert.Equal(700, BehindUsAt(fleet[1], fleet[1].NowMs));
            Assert.Equal(700 + 30_000, BehindUsAt(fleet[1], fleet[1].NowMs + 30));
            Assert.Equal(700, BehindUsAt(fleet[1], fleet[1].NowMs - 1));   // a pass that began after the other read the clock

            // Held up, a reactor's own clock stands still; so does the one's that looks, since its pass began.
            fleet[0].NowMs = fleet[1].NowMs = PassStartMsOf(fleet[1]) = Native.MonotonicMs - 10_000;
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to a reactor held up for ten seconds");
            PassStartMsOf(fleet[1]) = long.MaxValue;
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "it kept a socket the other, which waits, had room for");
        });

        runner.Test("accept balance: a reactor whose recvs wait for buffers is handed nothing, unless each connection has its own", () =>
        {
            foreach (Reactor[] fleet in new[] { Fleet(9_000, 0), IncrementalFleet() })
            {
                BehindUsOf(fleet[0]) = 9_000;
                FreeGidsOf(fleet[0])?.Push(1);
                FreeGidsOf(fleet[1])?.Push(1);
                StarvedOf(fleet[1]).Add(0);
                Assert.True(ForwardAccept(fleet[0], -1, 8080) == (FreeGidsOf(fleet[1]) is not null), "while they wait");
                Assert.True(!ForwardAccept(fleet[1], -1, 8080), "it handed its own to one further behind");
                StarvedOf(fleet[1]).Clear();
                Assert.True(ForwardAccept(fleet[0], -1, 8080), "once none waits");
            }
        });

        runner.Test("accept balance: a socket that finds the last group id gone goes back to the reactor that accepted it, and stays there: full too, that one closes it", () =>
        {
            Reactor[] fleet = IncrementalFleet();
            int fd = Native.eventfd(0, 0);   // as good as a socket here
            ForwardToTheLastPlace(fleet, fd, 8080);
            DrainPostQ(fleet[1]);
            Assert.True(!Closed(fd), "the full reactor closed it");
            Assert.Equal(0, HandedLatelyOf(fleet[1]));
            fleet[1].Stop();
            DrainPostQ(fleet[1]);
            Assert.True(!Closed(fd), "the full reactor kept it");

            DrainPostQ(fleet[0]);
            Assert.True(Closed(fd), "it did not stay");
            Assert.Equal((1, 0), (PoolOf(fleet[0]).Count, HandedLatelyOf(fleet[0])));   // its connection, for the next
        });

        runner.Test("accept balance: a socket handed to a reactor that gets no ring for it is closed there, and counts no more", () =>
        {
            Reactor reactor = IncrementalFleet()[0];   // no group id: shed as for want of locked memory, on any kernel
            HandedLatelyOf(reactor) = 1;
            int fd = Native.eventfd(0, 0);   // as good as a socket here
            StartConnection(reactor, fd, 8080, handedOver: true);
            Assert.Equal((true, 0), (Closed(fd), HandedLatelyOf(reactor)));
        });

        runner.Test("accept balance: a connection handed over is new for three seconds, one not used for three is quiet until something comes in on it or it sends, and one that sends for longer, has ended or is gone is neither, with the timeouts on or off", () =>
        {
            foreach (int timeoutMs in new[] { 60_000, 0 })
            {
                var reactor = new Reactor(0, Config(2) with { Tcp = new TcpOptions { AcceptBalance = true, ReadTimeoutMs = timeoutMs, SendTimeoutMs = timeoutMs } });
                JoinAcceptFleet(reactor);
                using Ring ring = Ring.Create(512);   // room for all of it: nothing here is submitted
                RingOf(reactor) = ring;
                TcpConnection conn = null!;
                foreach ((bool handedOver, string handler, (int, int)[] counts) in new[]
                {
                    // new and quiet ones: as it starts, three seconds on, with its last read three seconds ago, and used again
                    (true, "reads", new[] { (1, 0), (0, 0), (0, 1), (0, 0) }), (false, "reads", new[] { (0, 0), (0, 0), (0, 1), (0, 0) }),
                    (true, "sends", new[] { (1, 0), (0, 0), (0, 0), (0, 0) }), (true, "waits for something else", new[] { (1, 0), (0, 1), (0, 1), (0, 0) }),
                    (true, "has ended", new[] { (0, 0), (0, 0), (0, 0), (0, 0) }), (true, "reads", new[] { (1, 0), (0, 0), (0, 1), (0, 0) }),
                })
                {
                    foreach (string then in new[] { "something comes in", "it sends", "gone while new", "gone while quiet", "ended while new", "ended while quiet" })
                    {
                        reactor.TcpHandle = started =>
                        {
                            conn = started;
                            return handler switch { "reads" => Reads(started), "sends" => Sends(started), "has ended" => Task.CompletedTask, _ => new TaskCompletionSource().Task };
                        };
                        HandedLatelyOf(reactor) = handedOver ? 1 : 0;
                        StartConnection(reactor, int.MaxValue, 8080, handedOver);
                        DrainPostQ(reactor);
                        DrainFlushQ(reactor);
                        void Counted((int, int) expected, bool atOnce = false)
                        {
                            if (!atOnce)
                            {
                                CheckAll(reactor);
                                CheckAll(reactor);   // and counts it once
                            }
                            Assert.Equal((handedOver, handler, then, atOnce, expected), (handedOver, handler, then, atOnce, (HandedLatelyOf(reactor), QuietOf(reactor))));
                            Assert.Equal(expected.Item2 == 1 && handedOver ? 1 : 0, QuietHandedOverOf(reactor));
                        }
                        void Over()
                        {
                            if (then.StartsWith("ended"))
                            {
                                conn.MarkClosed();   // for its handler: its client stays
                            }
                            else
                            {
                                OnTcpRecvCompletionShared(reactor, conn.Slot, (ushort)conn.Generation, res: 0, flags: 0);   // its client has gone
                            }
                            Counted((0, 0), atOnce: true);
                            DrainPostQ(reactor);
                            Counted((0, 0));
                        }

                        Counted(counts[0]);
                        if (then.EndsWith("new"))
                        {
                            Over();
                            continue;
                        }
                        conn.HandedOverMs -= conn.HandedOverMs > 0 ? 3_000 : 0;
                        Counted(counts[1]);
                        conn.ReadParkedMs = Native.MonotonicMs - 3_000;
                        Counted(counts[2]);
                        if (then.EndsWith("quiet"))
                        {
                            Over();
                            continue;
                        }

                        reactor.NowMs = Native.MonotonicMs;
                        if (then == "something comes in")
                        {
                            conn.ReadParkedMs = reactor.NowMs;
                            OnTcpRecvCompletionShared(reactor, conn.Slot, (ushort)conn.Generation, res: 1, Native.IORING_CQE_F_MORE);
                        }
                        else if (conn.FlushSubmitted)
                        {
                            FinishSend(reactor, conn);   // and it sends again
                            DrainFlushQ(reactor);
                        }
                        else
                        {
                            conn.Write("x"u8);
                            _ = conn.FlushAsync();
                            DrainFlushQ(reactor);   // and there is no end to it
                        }
                        Counted(counts[3], atOnce: true);
                        Counted(counts[3]);
                        Over();
                    }
                }
            }
        });

        runner.Test("accept balance: quiet connections a reactor was handed fill it once they are new no more; those in use, or accepted by itself, don't", () =>
        {
            Reactor reactor = Fleet(0, 0)[0];
            using Ring ring = Ring.Create(64);
            RingOf(reactor) = ring;
            var conns = new List<TcpConnection>();
            reactor.TcpHandle = conn =>
            {
                conns.Add(conn);
                return conn.ReadAsync().AsTask();
            };
            // from the second round on with connections of the pool; the average is half of its quiet ones
            foreach ((int accepted, int handedOver, bool inUse, bool full) in new[]
            {
                (20, 0, false, false), (11, 9, false, true), (12, 8, false, false), (20, 9, true, false), (20, 0, false, false),
            })
            {
                HandedLatelyOf(reactor) = handedOver;
                for (int i = 0; i < accepted + handedOver; i++)
                {
                    StartConnection(reactor, int.MaxValue, 8080, handedOver: i >= accepted);
                }
                foreach (TcpConnection conn in conns.Take(inUse ? accepted : conns.Count))
                {
                    conn.ReadParkedMs -= 3_000;
                }
                CheckAll(reactor);
                Assert.Equal((accepted, handedOver, accepted, handedOver, false), (accepted, handedOver, QuietOf(reactor), HandedLatelyOf(reactor), QuietFullOf(reactor)));

                foreach (TcpConnection conn in conns.Skip(accepted))
                {
                    conn.HandedOverMs -= 3_000;
                }
                for (int tick = 1; tick <= 2; tick++)
                {
                    CheckAll(reactor);
                    Assert.Equal((tick, accepted, handedOver, 20, 0, full), (tick, accepted, handedOver, QuietOf(reactor), HandedLatelyOf(reactor), QuietFullOf(reactor)));
                }

                foreach (TcpConnection conn in conns)
                {
                    OnTcpRecvCompletionShared(reactor, conn.Slot, (ushort)conn.Generation, res: 0, flags: 0);   // its client has gone
                }
                DrainPostQ(reactor);
                Assert.True(PoolOf(reactor).Count >= conns.Count, $"only {PoolOf(reactor).Count} of {conns.Count} went back to the pool");
                conns.Clear();
            }
        });

        runner.Test("accept balance: a connection handed over is new for less than three seconds, and quiet from three on; it is next checked when the one or the other begins, every three seconds while it sends, and three seconds after a quiet one is used again at the latest", () =>
        {
            Reactor reactor = Fleet(0, 0)[0];
            using Ring ring = Ring.Create(8);
            RingOf(reactor) = ring;
            var conn = new TcpConnection(reactor, -1, 64, 8) { HandedOverMs = 1_000, ReadParkedMs = 2_000 };
            Track(reactor, conn);
            HandedLatelyOf(reactor) = 1;
            foreach ((long now, long next, int lately, int quiet) in new[]
            {
                (3_999L, 4_000L, 1, 0), (4_000L, 5_000L, 0, 0), (4_999L, 5_000L, 0, 0), (5_000L, long.MaxValue, 0, 1), (5_250L, long.MaxValue, 0, 1),
            })
            {
                Assert.Equal((now, next, lately, quiet), (now, CountQuiet(reactor, conn, now), HandedLatelyOf(reactor), QuietOf(reactor)));
            }

            foreach ((long before, long after) in new[] { (long.MaxValue, 9_000L), (7_000L, 7_000L) })   // the end of a clock, which stays
            {
                reactor.NowMs = 6_000;
                NextCheckMsOf(reactor)[conn.Slot] = before;
                (conn.CountedQuiet, QuietOf(reactor), QuietHandedOverOf(reactor)) = (true, 1, 1);
                conn.Write("x"u8);
                _ = conn.FlushAsync();
                DrainFlushQ(reactor);
                Assert.Equal((after, false, 0, 0), (NextCheckMsOf(reactor)[conn.Slot], conn.CountedQuiet, QuietOf(reactor), QuietHandedOverOf(reactor)));
                Assert.Equal((53_000L, 0), (CountQuiet(reactor, conn, 50_000), QuietOf(reactor)));   // it still sends
                reactor.NowMs = 60_000;
                FinishSend(reactor, conn);
            }
            Assert.Equal((63_000L, 0), (CountQuiet(reactor, conn, 62_999), QuietOf(reactor)));   // as of the end of that
            Assert.Equal((long.MaxValue, 1), (CountQuiet(reactor, conn, 63_000), QuietOf(reactor)));
            conn.Dispose();
        });

        runner.Test("accept balance: a socket that went back is served by the reactor that accepted it, with the port it came in on", () =>
        {
            Reactor[] fleet = IncrementalFleet();
            using Ring ring = Ring.Create(8);
            RingOf(fleet[0]) = ring;
            (Reactor?, int) served = default;
            fleet[0].TcpHandle = conn =>
            {
                served = (conn.Reactor, conn.ListenerPort);
                return Task.CompletedTask;
            };
            ForwardToTheLastPlace(fleet, int.MaxValue, 4321);
            DrainPostQ(fleet[1]);
            FreeGidsOf(fleet[0])!.Push(1);   // one of its connections has ended
            DrainPostQ(fleet[0]);
            Assert.True(served == (fleet[0], 4321), $"served there {served.Item1 == fleet[0]}, port {served.Item2}");
        }, !TestServer.KernelAtLeast(6, 12));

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
            BehindUsOf(b) = 9_000;
            Assert.True(!ForwardAccept(b, -1, 8080), "it handed a socket to nobody");
        });

        runner.Test("accept balance: a reactor that is stopped is handed nothing from then on, its loop started or not", () =>
        {
            Reactor[] fleet = Fleet(9_000, 0);
            Assert.True(ForwardAccept(fleet[0], -1, 8080), "control: it kept a socket the other had room for");
            fleet[1].Stop();
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "it handed a socket to a reactor that was stopped");
            PublishBehind(fleet[1], 0);   // the pass it stops in
            Assert.True(!ForwardAccept(fleet[0], -1, 8080), "a pass of a reactor that stops makes room on it");
        });

        runner.Test("accept balance: a socket handed to a reactor that stops is closed there, by its loop or once its teardown is over", () =>
        {
            Reactor[] fleet = Fleet(9_000, 0);
            int fd = Native.eventfd(0, 0);   // as good as a socket here
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            fleet[1].Stop();
            DrainPostQ(fleet[1]);
            Assert.True(Closed(fd), "the reactor that stops left it open");

            fleet = Fleet(9_000, 0);
            PostsClosedOf(fleet[1]) = true;   // the one that handed it on looked at it just before
            fd = Native.eventfd(0, 0);
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            Assert.True(Closed(fd), "the reactor that has stopped left it open");
        });

        runner.Test("accept balance: a socket handed on is served where it went, with the port it came in on", () =>
        {
            Reactor[] fleet = Fleet(9_000, 0);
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

        runner.Test("accept balance: an accept the kernel ended is armed again, its last socket handed on or served here, and not left in its completion", () =>
        {
            foreach ((int mine, int submits) in new[] { (9_000, 1), (0, 2) })   // the accept, and served here the connection's recv
            {
                Reactor[] fleet = Fleet(mine, 0);
                fleet[0].TcpHandle = static _ => Task.CompletedTask;
                using Ring ring = Ring.Create(8);
                RingOf(fleet[0]) = ring;
                int accepted = int.MaxValue;
                OnTcpAcceptCompletion(fleet[0], listenFd: -1, ref accepted, more: false);
                Assert.Equal((2L - submits, submits, -1), (fleet[0].AcceptsForwarded, ring.SubmitAndWait(0), accepted));   // -1: the teardown would close it
            }
        });

        runner.Test("accept balance: a socket that fails to start on the reactor it was handed to is closed, and ends that reactor, as one it accepted would", () =>
        {
            Reactor[] fleet = Fleet(9_000, 0);
            int fd = Native.eventfd(0, 0);
            Assert.True(ForwardAccept(fleet[0], fd, 8080), "it was not handed on");
            PoolOf(fleet[1]).Push(null!);   // which the start trips over
            Assert.Throws<NullReferenceException>(() => DrainPostQ(fleet[1]));   // out of the loop
            Assert.True(Closed(fd), "it stayed open");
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
            long ready = 0;
            bool began = false, waits = false;
            RunOne(reactor => reactor.SubmitTimeout(1, new Completion(() =>
            {
                ready = BehindUsOf(reactor) - 1000 * PassMsOf(reactor);
                began = PassStartMsOf(reactor) == reactor.NowMs;
                new Thread(() =>
                {
                    waits = SpinWait.SpinUntil(() => Volatile.Read(ref PassStartMsOf(reactor)) == long.MaxValue, 5_000);
                    reactor.Stop();
                }) { IsBackground = true }.Start();
            })));
            Assert.Equal((100L, true, true), (ready, began, waits));   // ready: the timeout alone
        });

        runner.Test("accept balance: a pass counts as long as it ran, without the ones before it and the wait after it", () =>
        {
            Reactor reactor = Fleet(0, 0)[0];
            using Ring ring = Ring.Create(8);
            RingOf(reactor) = ring;
            PassMsOf(reactor) = 10_000;   // the one before
            NextTickMsOf(reactor) = Native.MonotonicMs + 10_000;
            reactor.SubmitTimeout(60_000_000, new Completion(static () => { }));   // ends the wait, 60 ms after it began
            reactor.NowMs = Native.MonotonicMs - 60;   // when this one began
            WaitForCompletions(reactor);
            long since = Native.MonotonicMs - reactor.NowMs;
            Assert.True(PassMsOf(reactor) >= 60 && PassMsOf(reactor) <= since - 50, $"a pass of 60 ms, {since} with the wait, counted {PassMsOf(reactor)}");
        });
    }

    private static ServerConfig Config(int reactors, bool on = true)
        => new() { ReactorCount = reactors, Udp = null, Tcp = new TcpOptions { AcceptBalance = on } };

    // The reactors of one config, joined, each this far behind.
    private static Reactor[] Fleet(params int[] behindUs)
    {
        ServerConfig config = Config(behindUs.Length);
        Reactor[] fleet = [.. behindUs.Select((_, i) => new Reactor(i, config))];
        for (int i = 0; i < fleet.Length; i++)
        {
            JoinAcceptFleet(fleet[i]);
            BehindUsOf(fleet[i]) = behindUs[i];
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

    // The first hands a socket to the second, which has one group id left; by the time it gets there that one is gone.
    private static void ForwardToTheLastPlace(Reactor[] fleet, int fd, ushort port)
    {
        FreeGidsOf(fleet[1])!.Push(1);
        Assert.True(ForwardAccept(fleet[0], fd, port), "it was not handed on");
        FreeGidsOf(fleet[1])!.Pop();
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

    private static async Task Reads(TcpConnection conn)
    {
        while (true)
        {
            RecvSnapshot snapshot = await conn.ReadAsync();
            while (conn.TryGetItem(snapshot, out _))
            {
            }
            if (snapshot.IsClosed)
            {
                return;
            }
        }
    }

    // One send after another, each for as long as nothing ends it.
    private static async Task Sends(TcpConnection conn)
    {
        while (!conn.IsClosed)
        {
            conn.Write("x"u8);
            await conn.FlushAsync();
        }
    }

    // A tick that checks each connection: with times set by hand, whether it is due says nothing.
    private static void CheckAll(Reactor reactor)
    {
        Array.Clear(NextCheckMsOf(reactor));
        TcpSweep(reactor);
    }

    private static void PublishQuiet(Reactor reactor, int quiet, int handedOver)
    {
        (QuietOf(reactor), QuietHandedOverOf(reactor)) = (quiet, handedOver);
        PublishQuiet(reactor);
    }

    private static bool Closed(int fd) => new FileInfo($"/proc/self/fd/{fd}").LinkTarget is null;

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "JoinAcceptFleet")]
    private static extern void JoinAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "LeaveAcceptFleet")]
    private static extern void LeaveAcceptFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ForwardAccept")]
    private static extern bool ForwardAccept(Reactor reactor, int fd, ushort port);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "StartConnection")]
    private static extern void StartConnection(Reactor reactor, ref int accepted, ushort port, bool handedOver);

    private static void StartConnection(Reactor reactor, int clientFd, ushort port, bool handedOver) => StartConnection(reactor, ref clientFd, port, handedOver);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnTcpRecvCompletionShared")]
    private static extern void OnTcpRecvCompletionShared(Reactor reactor, int slot, ushort gen, int res, uint flags);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Track")]
    private static extern void Track(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "TcpSweep")]
    private static extern void TcpSweep(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "FinishSend")]
    private static extern void FinishSend(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainFlushQ")]
    private static extern void DrainFlushQ(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "CountQuiet")]
    private static extern long CountQuiet(Reactor reactor, TcpConnection conn, long now);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "PublishQuiet")]
    private static extern void PublishQuiet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_nextCheckMs")]
    private static extern ref long[] NextCheckMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_quietHandedOver")]
    private static extern ref int QuietHandedOverOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_quiet")]
    private static extern ref int QuietOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_quietAtTick")]
    private static extern ref int QuietAtTickOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_quietFull")]
    private static extern ref bool QuietFullOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lookedAt")]
    private static extern ref int LookedAtOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "PublishBehind")]
    private static extern void PublishBehind(Reactor reactor, uint ready);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "WaitForCompletions")]
    private static extern int WaitForCompletions(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainPostQ")]
    private static extern void DrainPostQ(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "BehindUsAt")]
    private static extern long BehindUsAt(Reactor reactor, long nowMs);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_acceptFleet")]
    private static extern ref Reactor?[]? FleetOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_behindUs")]
    private static extern ref long BehindUsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnTcpAcceptCompletion")]
    private static extern void OnTcpAcceptCompletion(Reactor reactor, int listenFd, ref int res, bool more);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ring")]
    private static extern ref Ring RingOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.StaticField, Name = "StartAccepted")]
    private static extern ref Action<object?> StartAcceptedOf(Reactor? reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handedLately")]
    private static extern ref int HandedLatelyOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slotsUsed")]
    private static extern ref int SlotsUsedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeSlots")]
    private static extern ref Stack<int> FreeSlotsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_passStartMs")]
    private static extern ref long PassStartMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_passMs")]
    private static extern ref long PassMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_nextTickMs")]
    private static extern ref long NextTickMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvStarved")]
    private static extern ref List<ulong> StarvedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeGids")]
    private static extern ref Stack<ushort>? FreeGidsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_pool")]
    private static extern ref Stack<TcpConnection> PoolOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_postsClosed")]
    private static extern ref bool PostsClosedOf(Reactor reactor);
}
