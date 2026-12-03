using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.CompilerServices;
using ioxide;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// A reactor around its start: what is handed to it before Run, a stop asked for before the loop, and a start the kernel
/// refuses.
/// </summary>
/// <remarks>
/// ReactorSetupTeardownTests looks at what a failed start frees and keeps (descriptors, rings, OnFault's timing), and
/// AffinityTests at a reactor that ran and stopped. Neither looks at a reactor before its Run has bound its thread, nor at
/// what a refused ring leaves on the thread and to the callers that still hold the reactor.
/// </remarks>
internal static class ReactorStartTests
{
    // Generous against a healthy return, which takes no time at all: the assertion is that it returns.
    private const int ReturnsWithinMs = 3_000;

    // The stop's deadline (Reactor.StopDrainMs).
    private const int StopDrainMs = 1_000;

    private const int ECANCELED = 125;

    public static void Register(Runner runner)
    {
        RegisterRingRefused(runner);
        RegisterRunOnce(runner);
        RegisterOpBeforeRun(runner);
        RegisterPostsBeforeRun(runner);
        RegisterStopBeforeRun(runner);
        RegisterStartFailedStoppers(runner);
        RegisterServices(runner);
    }

    private static void RegisterStartFailedStoppers(Runner runner)
    {
        // A client opened in OnStart registers its stopper there; when a later line of OnStart throws, the teardown that
        // follows is the only stop the reactor gets.
        runner.Test("start: a start that fails in OnStart runs the stoppers OnStart registered before the throw, once each, on the reactor's thread", () =>
        {
            var ran = new ConcurrentQueue<string>();
            Exception? reported = null;
            var reactor = new Reactor(0, new ServerConfig { ReactorCount = 1, Tcp = null, Udp = null, RecvBufferSize = 4096, RecvSlots = 64 })
            {
                OnStart = r =>
                {
                    r.AddStopper(() => ran.Enqueue($"first, on its thread: {ReferenceEquals(Reactor.Current, r)}"));
                    r.AddStopper(() => ran.Enqueue("second"));
                    throw new InvalidOperationException("fault-on-purpose");
                },
                OnFault = (_, e) => reported = e,
            };

            var thread = new Thread(reactor.Run) { IsBackground = true, Name = "start-failed-stoppers" };
            thread.Start();
            Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "Run did not return after OnStart threw");
            Assert.True(reported is InvalidOperationException { Message: "fault-on-purpose" }, $"the start failed elsewhere: {reported}");
            Assert.Equal("first, on its thread: True; second", string.Join("; ", ran));
        });
    }

    private static void RegisterServices(Runner runner)
    {
        runner.Test("start: a service added in OnStart is that reactor's alone, the last one added of a type wins, and one never added is refused by name", () =>
        {
            Reactor a = Bare(), b = new(1, new ServerConfig { ReactorCount = 2, Tcp = null, Udp = null, RecvBufferSize = 4096, RecvSlots = 64 });
            var seen = new ConcurrentDictionary<string, string>();
            using var both = new CountdownEvent(2);
            foreach ((Reactor reactor, string name) in new[] { (a, "a"), (b, "b") })
            {
                reactor.OnStart = r =>
                {
                    r.AddService(new List<string> { $"{name}, replaced" });
                    r.AddService(new List<string> { name });
                    seen[name] = r.GetService<List<string>>()[0];
                    try
                    {
                        r.GetService<Queue<string>>();
                        seen[$"{name} missing"] = "found";
                    }
                    catch (InvalidOperationException e)
                    {
                        seen[$"{name} missing"] = e.Message;
                    }
                    both.Signal();
                };
            }

            var threads = new[] { new Thread(a.Run) { IsBackground = true }, new Thread(b.Run) { IsBackground = true } };
            foreach (Thread thread in threads)
            {
                thread.Start();
            }
            try
            {
                Assert.True(both.Wait(10_000), "the reactors never started");
                Assert.Equal("a", seen["a"]);
                Assert.Equal("b", seen["b"]);
                Assert.Equal("a", a.GetService<List<string>>()[0]);   // and read from another thread once added
                Assert.True(seen["a missing"].Contains("Queue`1") && seen["a missing"].Contains("reactor 0") && seen["a missing"].Contains("AddService"),
                    $"a service never added was refused as: {seen["a missing"]}");
            }
            finally
            {
                a.Stop();
                b.Stop();
                foreach (Thread thread in threads)
                {
                    Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "a reactor did not stop");
                }
            }
        });
    }

    private static void RegisterRingRefused(Runner runner)
    {
        // Run binds the thread (its id, Reactor.Current) before it creates the ring, so a ring the kernel refuses has to be
        // torn down as a start that fails later is (a port taken, OnStart throwing): the teardown is what unbinds the thread
        // and closes the post queue. Run used to return from the refused ring's own catch without it, and left the reactor
        // looking like a running one with nothing running it, so whoever still held it waited forever (#669).
        runner.Test("start: a reactor whose ring the kernel refused is a stopped one: a switch, a post and a ring op from another thread end, and the thread that ran it is not its reactor's", () =>
        {
            SkipUnlessRefused();
            Exception? reported = null;
            var reactor = new Reactor(0, RefusedConfig())
            {
                OnFault = (_, e) => reported = e,
            };

            Exception? escaped = null;
            ThreadView? there = null;
            var thread = new Thread(() =>
            {
                escaped = Catch(reactor.Run);   // past OnFault: the teardown's own, say; on a host's bare thread it ends the process
                there = ViewFrom(reactor);
            }) { IsBackground = true, Name = "ring-refused" };
            thread.Start();

            Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "Run did not return after the ring was refused");
            Assert.True(IsRefusal(reported), $"control: the start did not fail on the refused ring: {reported?.Message ?? "no fault"}");
            Assert.True(escaped is null, $"Run threw past OnFault: {escaped?.GetType().Name}: {escaped?.Message}");

            List<string> problems = StoppedProblems(reactor, there);
            Assert.True(problems.Count == 0, "a reactor whose ring was refused was left half started: " + string.Join("; ", problems));
        });

        // Without OnFault the refusal propagates out of Run, as every other fault does: after the teardown, which the
        // finally runs on the way out, so a host that catches it around Run holds a stopped reactor. The teardown has no
        // ring to free there, nor a number to keep on /dev/null (#573): neither was ever made.
        runner.Test("start: a refused ring with no OnFault set propagates out of Run as itself, and leaves a stopped reactor and no descriptor behind", () =>
        {
            SkipUnlessRefused();
            var reactor = new Reactor(0, RefusedConfig());
            WarmUp();
            int fdsBefore = FdCount.Stable();
            HashSet<int> devNullsBefore = ExecInheritance.Referring("/dev/null");
            int ringsBefore = IoUringMappings();

            Exception? escaped = null;
            ThreadView? there = null;
            var thread = new Thread(() =>
            {
                escaped = Catch(reactor.Run);
                there = ViewFrom(reactor);
            }) { IsBackground = true, Name = "ring-refused-unhandled" };
            thread.Start();

            Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "Run did not return after the ring was refused");
            Assert.True(IsRefusal(escaped),
                $"what propagated out of Run was not the refused ring: {escaped?.GetType().Name}: {escaped?.Message ?? "nothing"}");

            List<string> problems = StoppedProblems(reactor, there);

            HashSet<int> devNulls = ExecInheritance.Referring("/dev/null");
            devNulls.ExceptWith(devNullsBefore);
            if (devNulls.Count != 0)
            {
                problems.Add($"it kept /dev/null at {string.Join(", ", devNulls)}, a number its ring never had");
            }
            int rings = IoUringMappings();
            if (rings > ringsBefore)
            {
                problems.Add($"it left {rings - ringsBefore} io_uring mappings");
            }
            int leaked = FdCount.Stable() - fdsBefore;
            if (leaked > 2)
            {
                problems.Add($"it left {leaked} more descriptors open");
            }

            Assert.True(problems.Count == 0, "a reactor whose ring was refused, with no OnFault, was left half started: " + string.Join("; ", problems));
        });

        // What was posted before the teardown is in the queue when it runs, and ends there as it does on any reactor that
        // stops: posts made before Run, which wait for a loop, and posts another thread makes while OnFault runs, the
        // reactor's thread still bound.
        runner.Test("start: what was posted to a reactor before its refused ring's teardown ends as on a stopped one: a post and a switch made before Run, and a post and a switch from another thread while OnFault runs", () =>
        {
            SkipUnlessRefused();
            var ran = new ConcurrentQueue<string>();
            Exception? reported = null;
            Task? switchedInFault = null;
            var reactor = new Reactor(0, RefusedConfig())
            {
                OnFault = (r, e) =>
                {
                    reported = e;
                    var other = new Thread(() =>
                    {
                        r.ScheduleOnReactor(_ => ran.Enqueue("a post made during OnFault"), null);
                        switchedInFault = SwitchTo(r);
                    }) { IsBackground = true, Name = "posts-in-fault" };
                    other.Start();
                    other.Join();
                },
            };

            reactor.ScheduleOnReactor(_ => ran.Enqueue("a post made before Run"), null);
            Task switchedBefore = SwitchTo(reactor);

            Exception? escaped = null;
            var thread = new Thread(() => escaped = Catch(reactor.Run)) { IsBackground = true, Name = "ring-refused-posted" };
            thread.Start();
            Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "Run did not return after the ring was refused");
            Assert.True(IsRefusal(reported), $"control: the start did not fail on the refused ring: {reported?.Message ?? "no fault"}");
            Assert.True(escaped is null, $"Run threw past OnFault: {escaped?.GetType().Name}: {escaped?.Message}");

            var problems = new List<string>();
            foreach ((string when, Task? switched) in new[] { ("before Run", switchedBefore), ("during OnFault", switchedInFault) })
            {
                if (switched is null)
                {
                    problems.Add($"control: no switch was made {when}");
                }
                else if (!((IAsyncResult)switched).AsyncWaitHandle.WaitOne(ReturnsWithinMs))
                {
                    problems.Add($"a ReactorSwitch made {when} never resumed");
                }
                else if (switched.Exception?.InnerException is not ObjectDisposedException)
                {
                    problems.Add($"a ReactorSwitch made {when} ended {switched.Status}, not in ObjectDisposedException");
                }
            }

            // The teardown drops them before Run returns, as a stop drops what it finds: none of them would ever have run.
            if (!ran.IsEmpty)
            {
                problems.Add($"{string.Join(" and ", ran)} ran, on a reactor that never ran");
            }
            if (QueuedPosts(reactor) != 0)
            {
                problems.Add($"{QueuedPosts(reactor)} posts are left in its queue");
            }

            Assert.True(problems.Count == 0, "what was posted to a reactor whose ring was refused did not end: " + string.Join("; ", problems));
        });

        // OnFault runs before the teardown, on the reactor's thread, still bound: an op made there takes the direct way,
        // which led into the ring that was never made, and one from another thread was taken for a ring that would never
        // submit it. With no ring the reactor takes no op from OnFault on, from any thread.
        runner.Test("start: a ring op made while a refused ring's OnFault runs is refused with ObjectDisposedException, on the reactor's thread and from another, not taken for a ring that was never made", () =>
        {
            SkipUnlessRefused();
            Exception? reported = null;
            bool onReactorThread = false;
            object here = "OnFault never ran", elsewhere = "OnFault never ran";
            var reactor = new Reactor(0, RefusedConfig())
            {
                OnFault = (r, e) =>
                {
                    reported = e;
                    onReactorThread = r.OnReactorThread;
                    here = Submit(r);
                    var other = new Thread(() => elsewhere = Submit(r)) { IsBackground = true, Name = "op-in-fault" };
                    other.Start();
                    other.Join();
                },
            };

            Exception? escaped = null;
            var thread = new Thread(() => escaped = Catch(reactor.Run)) { IsBackground = true, Name = "ring-refused-op" };
            thread.Start();
            Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "Run did not return after the ring was refused");
            Assert.True(IsRefusal(reported), $"control: the start did not fail on the refused ring: {reported?.Message ?? "no fault"}");
            Assert.True(escaped is null, $"Run threw past OnFault: {escaped?.GetType().Name}: {escaped?.Message}");
            Assert.True(onReactorThread, "control: OnFault did not run on the reactor's thread");

            const string Refused = $"threw {nameof(ObjectDisposedException)}";
            string hereEnded = Outcome(here), elsewhereEnded = Outcome(elsewhere);
            Assert.True(hereEnded == Refused && elsewhereEnded == Refused,
                $"a RingTimer wait made during OnFault on the reactor's thread {hereEnded}, and one from another thread {elsewhereEnded}; both should have {Refused}");

            // The wait it took, or what refused it.
            static object Submit(Reactor reactor)
            {
                try
                {
                    return new RingTimer(reactor).DelayAsync(60_000).AsTask();
                }
                catch (Exception e)
                {
                    return e;
                }
            }

            // Looked at once Run has returned: a wait taken can only end with the teardown, after OnFault.
            static string Outcome(object submitted) => submitted switch
            {
                Exception e => $"threw {e.GetType().Name}",
                Task<int> wait => wait.Wait(ReturnsWithinMs) ? $"was taken, and completed with {wait.Result}" : "was taken, and never completed",
                _ => $"{submitted}",
            };
        });

        foreach (bool rebalance in new[] { false, true })
        {
            string mode = rebalance ? "Rebalance" : "no Rebalance";

            // A host's reactors share one config, and each makes its own ring, which the kernel can refuse one of and not the
            // others (RLIMIT_MEMLOCK or the descriptor limit used up by the rings before it). That one never joins the fleet:
            // its teardown must leave the fleet alone, the others' looks must go over its empty place while they serve, and
            // the stop a host then makes of all it started has to reach it and end.
            runner.Test($"start: a fleet one of whose rings the kernel refused serves on the others, the refused one is a stopped one, and the whole fleet's stop ends ({mode})", () =>
            {
                SkipUnlessRefused();
                const int Size = 3, Refused = 1;
                int port = TestServer.NextPort();
                var config = new ServerConfig
                {
                    ReactorCount = Size,
                    RecvBufferSize = 4096,
                    RecvSlots = 64,
                    Tcp = new TcpOptions
                    {
                        Port = (ushort)port,
                        WriteSlabSize = 4096,
                        PoolMax = 8,
                        RecvQueueEntries = 64,
                        Rebalance = rebalance,
                        RebalanceIntervalMs = 3 * Reactor.TickMs,   // a look every three ticks, the least there is
                    },
                };

                WarmUp();
                int fdsBefore = FdCount.Stable();
                HashSet<int> devNullsBefore = ExecInheritance.Referring("/dev/null");
                int ringsBefore = IoUringMappings();

                var faults = new ConcurrentQueue<string>();
                var reactors = new Reactor[Size];
                var threads = new Thread[Size];
                using var started = new CountdownEvent(Size - 1);
                for (int i = 0; i < Size; i++)
                {
                    Reactor reactor = reactors[i] = new Reactor(i, config)
                    {
                        TcpHandle = Handlers.Raw,
                        OnStart = _ => started.Signal(),
                        OnFault = (r, e) => faults.Enqueue($"r{r.ShardIndex}: {e.Message}"),
                    };
                    threads[i] = new Thread(() =>
                    {
                        if (Catch(reactor.Run) is { } e)
                        {
                            faults.Enqueue($"r{reactor.ShardIndex}: Run threw past OnFault: {e.GetType().Name}: {e.Message}");
                        }
                    }) { IsBackground = true, Name = $"refused-fleet-{i}" };
                }

                // Its config is the others', so it is of their fleet; more entries than any kernel takes refuse its ring alone.
                RingEntriesOf(reactors[Refused]) = 65_536;

                try
                {
                    // The others first, so the refused one is torn down while their fleet runs, a member short.
                    for (int i = 0; i < Size; i++)
                    {
                        if (i != Refused)
                        {
                            threads[i].Start();
                        }
                    }
                    Assert.True(started.Wait(10_000), $"the fleet's other reactors never started: {string.Join("; ", faults)}");
                    threads[Refused].Start();
                    Assert.True(threads[Refused].Join(10_000), "the reactor whose ring was refused never returned from Run");
                    Assert.True(faults.Count == 1 && faults.First().StartsWith($"r{Refused}: ", StringComparison.Ordinal) && faults.First().Contains("32768"),
                        $"the faults were not the refused ring's alone: {string.Join("; ", faults)}");

                    List<string> problems = StoppedProblems(reactors[Refused], there: null);
                    Assert.True(problems.Count == 0, "the fleet's reactor whose ring was refused was left half started: " + string.Join("; ", problems));

                    // With Rebalance, on until the fleet has made a look among the requests, and one more after it: the look goes
                    // over the members, the refused one's place empty, while the other two serve.
                    long lookBefore = rebalance ? PairedLook(reactors[0]) : 0;
                    int sinceLook = rebalance ? -1 : 0;   // requests served since the look was seen; -1 before
                    var watch = Stopwatch.StartNew();
                    for (int i = 0; i < 12 || sinceLook < 1; i++)
                    {
                        Assert.True(watch.ElapsedMilliseconds < 10_000,
                            $"the fleet made no look in {watch.ElapsedMilliseconds} ms of requests, so none went over the refused one's place");
                        if (sinceLook < 0 && PairedLook(reactors[0]) != lookBefore)
                        {
                            sinceLook = 0;
                        }
                        (int status, string body) = Client.Get(port, "/");
                        Assert.Equal(200, status);
                        Assert.Equal("ok", body);
                        if (sinceLook >= 0)
                        {
                            sinceLook++;
                        }
                        Thread.Sleep(100);
                    }

                    // As a host stops what it started: every reactor, the one whose ring was refused included.
                    foreach (Reactor reactor in reactors)
                    {
                        reactor.Stop();
                    }
                    Assert.True(threads.All(thread => thread.Join(10_000)), "a reactor of the fleet did not stop");
                }
                finally
                {
                    foreach (Reactor reactor in reactors)
                    {
                        reactor.Stop();
                    }
                    foreach (Thread thread in threads)
                    {
                        if (thread.ThreadState != System.Threading.ThreadState.Unstarted)
                        {
                            thread.Join(10_000);
                        }
                    }
                }

                Assert.True(!Accepts(port), "a listener of the stopped fleet still accepts");
                Assert.True(faults.Count == 1, $"the stop faulted a reactor: {string.Join("; ", faults)}");

                HashSet<int> devNulls = ExecInheritance.Referring("/dev/null");
                devNulls.ExceptWith(devNullsBefore);
                Assert.True(devNulls.Count == 0, $"the fleet kept /dev/null at {string.Join(", ", devNulls)}, where no start failed with a ring made");
                int rings = IoUringMappings();
                Assert.True(rings <= ringsBefore, $"the stopped fleet left {rings - ringsBefore} io_uring mappings");
                int leaked = FdCount.Stable() - fdsBefore;
                Assert.True(leaked <= 2, $"the stopped fleet left {leaked} more descriptors open");
            });
        }
    }

    private static void RegisterRunOnce(Runner runner)
    {
        // What a run makes is kept in the reactor's fields, and its teardown frees what they hold when it comes. A second Run
        // after the first had stopped started already stopped: it ran OnStart again and returned at once, telling no one.
        runner.Test("start: a reactor runs once: Run again, once it has run and stopped, throws InvalidOperationException and starts nothing", () =>
        {
            int starts = 0;
            using var started = new ManualResetEventSlim();
            Reactor reactor = Bare();
            reactor.OnStart = _ =>
            {
                Interlocked.Increment(ref starts);
                started.Set();
            };
            var thread = new Thread(reactor.Run) { IsBackground = true, Name = "runs-once" };
            thread.Start();
            Assert.True(started.Wait(TimeSpan.FromSeconds(10)), "the reactor never started");
            reactor.Stop();
            Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "the reactor did not stop");

            Exception? again = Catch(reactor.Run);
            Assert.True(again is InvalidOperationException && again.Message.Contains("runs once"), $"a second Run {Describe(again)}");
            Assert.True(starts == 1, $"OnStart ran {starts} times");
            Assert.True(!reactor.OnReactorThread && Reactor.Current is null, "the second Run bound its caller's thread to the reactor");
        });

        // A host that restarts a reactor from its OnFault, on a thread of its own, would have the first run's teardown, still to
        // come, unmap the second run's ring under it. Here the cause is left in place, so that a second run let through ends
        // in a refused ring of its own, which fails the test, rather than in a ring unmapped under it, which ends the process.
        runner.Test("start: a reactor whose ring was refused runs once too: Run again, from OnFault or once the first Run has returned, throws InvalidOperationException, and the first run ends as it would have", () =>
        {
            SkipUnlessRefused();
            var faults = new ConcurrentQueue<string>();
            Exception? fromOnFault = null;
            bool restarted = false;
            var reactor = new Reactor(0, RefusedConfig())
            {
                OnFault = (r, e) =>
                {
                    faults.Enqueue(e.Message);
                    if (restarted)
                    {
                        return;
                    }
                    restarted = true;
                    var restart = new Thread(() => fromOnFault = Catch(r.Run)) { IsBackground = true, Name = "restart-from-onfault" };
                    restart.Start();
                    restart.Join(TimeSpan.FromSeconds(10));
                },
            };

            Exception? escaped = null;
            ThreadView? there = null;
            var thread = new Thread(() =>
            {
                escaped = Catch(reactor.Run);
                there = ViewFrom(reactor);
            }) { IsBackground = true, Name = "ring-refused-once" };
            thread.Start();
            Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "Run did not return after the ring was refused");
            Assert.True(escaped is null, $"Run threw past OnFault: {escaped?.GetType().Name}: {escaped?.Message}");

            Exception? after = Catch(reactor.Run);

            var problems = new List<string>();
            if (!(fromOnFault is InvalidOperationException && fromOnFault.Message.Contains("runs once")))
            {
                problems.Add($"a Run from OnFault {Describe(fromOnFault)}");
            }
            if (!(after is InvalidOperationException && after.Message.Contains("runs once")))
            {
                problems.Add($"a Run once the first had returned {Describe(after)}");
            }
            if (faults.Count != 1 || !faults.First().Contains("32768"))
            {
                problems.Add($"OnFault was told {faults.Count} times: {string.Join("; ", faults)}");
            }
            problems.AddRange(StoppedProblems(reactor, there));
            Assert.True(problems.Count == 0, "a reactor whose ring was refused ran again: " + string.Join("; ", problems));
        });
    }

    private static void RegisterOpBeforeRun(Runner runner)
    {
        // IRingHost is "safe from any thread". Before Run has bound its thread the reactor's id is 0, which the submit
        // takes for "on the reactor": it goes the direct way, takes an op slot and its deadline, and dereferences a ring
        // that does not exist yet. The slot is never given back, so the stop that comes later waits out its deadline.
        runner.Pending("start: a ring op submitted before Run is taken or refused, not a NullReferenceException, and leaves nothing to hold up the stop", () =>
        {
            Reactor reactor = Bare();
            Exception? threw = null;
            Task<int>? wait = null;
            try
            {
                wait = new RingTimer(reactor).DelayAsync(1).AsTask();
            }
            catch (Exception e)
            {
                threw = e;
            }

            using var started = new ManualResetEventSlim();
            Exception? fault = null;
            reactor.OnStart = _ => started.Set();
            reactor.OnFault = (_, e) => fault = e;
            var thread = new Thread(reactor.Run) { IsBackground = true, Name = "op-before-run" };
            thread.Start();
            Assert.True(started.Wait(TimeSpan.FromSeconds(10)), "the reactor never started");

            var problems = new List<string>();
            if (threw is NullReferenceException)
            {
                problems.Add("a ring op submitted before Run threw NullReferenceException");
            }
            if (wait is not null && !wait.Wait(ReturnsWithinMs))
            {
                problems.Add("a ring op taken before Run never completed once the reactor ran");
            }

            var watch = Stopwatch.StartNew();
            reactor.Stop();
            Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "the reactor did not stop");
            long ms = watch.ElapsedMilliseconds;
            if (ms >= StopDrainMs / 2)
            {
                problems.Add($"its stop then took {ms} ms, the whole of its deadline: the op slot the failed submit took was never given back");
            }
            if (fault is not null)
            {
                problems.Add($"the reactor faulted: {fault.Message}");
            }

            Assert.True(problems.Count == 0, string.Join("; ", problems));
        }, because: "#670: SubmitTimeout/SubmitClientOp take _reactorThreadId == 0 (Run not started) for the reactor's own thread "
                    + "and write the SQE directly, into a ring that is still null; AllocOpSlot has run by then, and the slot it "
                    + "took keeps the stop waiting for an op that never completes",
           failsWith: "NullReferenceException");
    }

    private static void RegisterPostsBeforeRun(Runner runner)
    {
        runner.Test("start: what is posted to a reactor before it runs, a switch included, runs on its thread once it does, after OnStart, in order", () =>
        {
            Reactor reactor = Bare();
            var order = new ConcurrentQueue<string>();
            reactor.ScheduleOnReactor(_ => order.Enqueue($"post on its thread: {reactor.OnReactorThread}"), null);
            Task switched = SwitchThenNote(reactor, order);
            reactor.OnStart = _ => order.Enqueue("OnStart");

            var thread = new Thread(reactor.Run) { IsBackground = true, Name = "posts-before-run" };
            thread.Start();
            try
            {
                Assert.True(switched.Wait(ReturnsWithinMs), "a switch made before Run never resumed once the reactor ran");
                Assert.Equal("OnStart; post on its thread: True; switch on its thread: True, current: True", string.Join("; ", order));
            }
            finally
            {
                reactor.Stop();
                Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "the reactor did not stop");
            }
        });
    }

    private static void RegisterStopBeforeRun(Runner runner)
    {
        foreach (bool fromOnStart in new[] { false, true })
        {
            string when = fromOnStart ? "from OnStart" : "before Run";

            runner.Test($"start: a stop asked for {when} ends the run as a stop: OnStart runs, nothing faults, Run returns at once and keeps no descriptor", () =>
            {
                int port = TestServer.NextPort();
                bool onStartRan = false;
                Exception? fault = null;
                var reactor = new Reactor(0, new ServerConfig
                {
                    ReactorCount = 1,
                    RecvBufferSize = 4096,
                    RecvSlots = 64,
                    Tcp = new TcpOptions { Port = (ushort)port, WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
                })
                {
                    TcpHandle = static (_, connection) =>
                    {
                        connection.DecRef();
                        return Task.CompletedTask;
                    },
                    OnStart = r =>
                    {
                        onStartRan = true;
                        if (fromOnStart)
                        {
                            r.Stop();
                        }
                    },
                    OnFault = (_, e) => fault = e,
                };

                WarmUp();
                int fdsBefore = FdCount.Stable();
                HashSet<int> devNullsBefore = ExecInheritance.Referring("/dev/null");
                if (!fromOnStart)
                {
                    reactor.Stop();
                }

                var watch = Stopwatch.StartNew();
                var thread = new Thread(reactor.Run) { IsBackground = true, Name = $"stop-{(fromOnStart ? "onstart" : "before")}" };
                thread.Start();
                Assert.True(thread.Join(TimeSpan.FromSeconds(10)), $"Run did not return after a stop asked for {when}");
                long ms = watch.ElapsedMilliseconds;

                Assert.True(onStartRan, "OnStart never ran");
                Assert.True(fault is null, $"the stop ended in a fault: {fault?.Message}");
                Assert.True(ms < StopDrainMs / 2, $"Run took {ms} ms to return");
                Assert.True(!Accepts(port), "its listener still accepts after Run returned");

                HashSet<int> devNulls = ExecInheritance.Referring("/dev/null");
                devNulls.ExceptWith(devNullsBefore);
                Assert.True(devNulls.Count == 0, $"the run kept /dev/null at {string.Join(", ", devNulls)}, as a failed start does");
                int leaked = FdCount.Stable() - fdsBefore;
                Assert.True(leaked <= 2, $"the run left {leaked} more descriptors open");
            });
        }
    }

    private static async Task SwitchTo(Reactor reactor) => await new ReactorSwitch(reactor);

    private static async Task SwitchThenNote(Reactor reactor, ConcurrentQueue<string> order)
    {
        await new ReactorSwitch(reactor);
        order.Enqueue($"switch on its thread: {reactor.OnReactorThread}, current: {ReferenceEquals(Reactor.Current, reactor)}");
    }

    private static int QueuedPosts(Reactor reactor)
        => ((ICollection)typeof(Reactor).GetField("_postQ", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(reactor)!).Count;

    // More entries than any kernel takes (32768 is the most): the ring is refused with EINVAL, as every ring is where io_uring
    // is disabled (EPERM) or missing (ENOSYS).
    private static ServerConfig RefusedConfig() => new() { ReactorCount = 1, RingEntries = 65_536, Tcp = null, Udp = null };

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ringEntries")]
    private static extern ref uint RingEntriesOf(Reactor reactor);

    // Every kernel since 5.4 refuses more than 32768 entries, and ioxide never asks it to clamp them. One that took them would
    // leave these tests no refused ring to look at, and their reactors running: they skip there instead.
    private static void SkipUnlessRefused()
    {
        try
        {
            Ring.Create(65_536).Dispose();
        }
        catch (InvalidOperationException e) when (IsRefusal(e))
        {
            return;
        }
        throw new SkipException("this kernel takes a ring of 65536 entries, so there is no refused ring to look at");
    }

    // The refusal RefusedConfig meets: the message names the most a kernel takes.
    private static bool IsRefusal(Exception? e) => e is InvalidOperationException && e.Message.Contains("32768");

    private static Exception? Catch(Action action)
    {
        try
        {
            action();
            return null;
        }
        catch (Exception e)
        {
            return e;
        }
    }

    private static string Describe(Exception? e) => e is null ? "returned without an exception" : $"threw {e.GetType().Name}: {e.Message}";

    // The last look its Rebalance fleet made (Reactor.Fleet.Paired), whether or not it paired anyone; before it joins, none.
    private static long PairedLook(Reactor reactor)
    {
        object? fleet = typeof(Reactor).GetField("_fleetOf", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(reactor);
        return fleet is null ? long.MinValue : (long)fleet.GetType().GetField("Paired")!.GetValue(fleet)!;
    }

    // What the thread that ran a reactor finds of it once Run has returned: read before anything else is done there.
    private sealed record ThreadView(bool OnReactorThread, bool Current, string Submitted);

    private static ThreadView ViewFrom(Reactor reactor)
    {
        bool onReactorThread = reactor.OnReactorThread;
        bool current = ReferenceEquals(Reactor.Current, reactor);
        string submitted;
        try
        {
            _ = new RingTimer(reactor).DelayAsync(1);
            submitted = "accepted";
        }
        catch (Exception e)
        {
            submitted = e.GetType().Name;
        }
        return new ThreadView(onReactorThread, current, submitted);
    }

    // What a stopped reactor is to whoever still holds it: a switch to it throws, nothing posted to it is left queued, a ring
    // op is refused or ends, and the thread that ran it (when given) is not its reactor's any more.
    private static List<string> StoppedProblems(Reactor reactor, ThreadView? there)
    {
        var problems = new List<string>();

        Task switched = SwitchTo(reactor);
        if (!((IAsyncResult)switched).AsyncWaitHandle.WaitOne(ReturnsWithinMs))
        {
            problems.Add("a ReactorSwitch to it from another thread never resumed");
        }
        else if (switched.Exception?.InnerException is not ObjectDisposedException)
        {
            problems.Add($"a ReactorSwitch to it ended {switched.Status}, not in ObjectDisposedException");
        }

        reactor.ScheduleOnReactor(static _ => { }, null);
        if (QueuedPosts(reactor) != 0)
        {
            problems.Add($"{QueuedPosts(reactor)} posts are left in its queue, where nothing will ever run them");
        }

        Exception? submitted = null;
        Task<int>? wait = null;
        try
        {
            wait = new RingTimer(reactor).DelayAsync(1).AsTask();
        }
        catch (Exception e)
        {
            submitted = e;
        }
        if (submitted is not ObjectDisposedException && (wait is null || !wait.Wait(ReturnsWithinMs)))
        {
            problems.Add(submitted is null
                ? "a RingTimer wait on it from another thread was taken and never completed"
                : $"a RingTimer wait on it threw {submitted.GetType().Name}, not ObjectDisposedException");
        }

        if (there is null)
        {
            return problems;
        }
        if (there.OnReactorThread)
        {
            problems.Add("the thread that ran it still passes OnReactorThread");
        }
        if (there.Current)
        {
            problems.Add("Reactor.Current on the thread that ran it is still the reactor");
        }
        if (there.Submitted != nameof(ObjectDisposedException))
        {
            problems.Add($"a RingTimer wait on it from the thread that ran it ended in {there.Submitted}, not ObjectDisposedException");
        }
        return problems;
    }

    // The runtime opens descriptors of its own the first time a process connects a socket, a reactor writes to the console
    // or tears down, or a RingTimer is made (an assembly's mappings, the signal pipe): done here, before a test counts its
    // descriptors, so they are not taken for what it left open when it is the first in its process.
    private static void WarmUp()
    {
        int port = TestServer.Start(Handlers.Raw);
        Assert.Equal(200, Client.Get(port, "/").Status);
        TestServer.StopAll();
        _ = new RingTimer(Bare());
    }

    // Two lines of /proc/self/maps per ring: the SQ/CQ rings and the SQEs.
    private static int IoUringMappings()
        => File.ReadLines("/proc/self/maps").Count(line => line.Contains("anon_inode:[io_uring]", StringComparison.Ordinal));

    // A reactor with no transport: it runs, and stops, without a port.
    private static Reactor Bare() => new(0, new ServerConfig { ReactorCount = 1, Tcp = null, Udp = null, RecvBufferSize = 4096, RecvSlots = 64 });

    // A connect completes into a listener's backlog without anyone accepting, so it succeeds exactly while the socket listens.
    private static bool Accepts(int port)
    {
        using var probe = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        try
        {
            probe.Connect(IPAddress.Loopback, port);
            return true;
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionRefused)
        {
            return false;
        }
    }
}
