using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using ioxide;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// The loop's passes: what one pass runs and what waits for the next, the wake poll the kernel can end, a signal that
/// interrupts the wait, and user code the loop calls that throws.
/// </summary>
/// <remarks>
/// AffinityTests and PostTests look at where a post runs and in what order; nothing looked at what a post made from a
/// post does to the rest of the pass, at the wake poll's re-arm (which only a completion queue the kernel could not
/// post to reaches), at a signal reaching a parked reactor (#220 is guarded at the syscall wrapper only), or at a
/// ticker or a client completion that throws.
/// </remarks>
internal static class ReactorLoopTests
{
    public static void Register(Runner runner)
    {
        RegisterYieldLoop(runner);
        RegisterWakeAfterOverflow(runner);
        RegisterSignal(runner);
        RegisterBusyTicker(runner);
        RegisterThrowingTicker(runner);
        RegisterThrowingCompletion(runner);
        RegisterThrowingCompletionInBatch(runner);
        RegisterThrowingContinuation(runner);
        RegisterThrowingCancelAtStop(runner);
        RegisterThrowingCancelAfterStop(runner);
    }

    private const int BusyMs = 1_500;

    private static void RegisterBusyTicker(Runner runner)
    {
        // The tick is checked on every pass, not left to the wait running out, because a busy reactor's wait never does.
        runner.Test("loop: tickers run every tick on a reactor whose wait never runs out, busy with one completion after another", () =>
        {
            string verdict = OnReactor.Run(async r =>
            {
                var ticks = new List<long>();
                r.AddTicker(() => ticks.Add(Stopwatch.GetTimestamp()));

                var timer = new RingTimer(r);
                long start = Stopwatch.GetTimestamp();
                long waits = 0;
                while (Stopwatch.GetElapsedTime(start).TotalMilliseconds < BusyMs)
                {
                    await timer.DelayNanosecondsAsync(1);   // done in microseconds: every wait of the loop ends on a completion
                    waits++;
                }

                double longest = ticks.Zip(ticks.Skip(1), (a, b) => Stopwatch.GetElapsedTime(a, b).TotalMilliseconds).DefaultIfEmpty(BusyMs).Max();
                return $"{ticks.Count} {waits} {longest:F0}";
            });

            string[] fields = verdict.Split(' ');
            Assert.True(fields.Length == 3, verdict);
            (int ticks, long waits, int longest) = (int.Parse(fields[0]), long.Parse(fields[1]), int.Parse(fields[2]));
            Assert.True(waits >= 1_000, $"only {waits} waits in {BusyMs} ms, so the reactor was not kept busy");
            Assert.True(ticks >= BusyMs / Reactor.TickMs - 2, $"{ticks} ticks in {BusyMs} ms of a busy reactor, not about {BusyMs / Reactor.TickMs}");
            Assert.True(longest <= 2 * Reactor.TickMs, $"{longest} ms went by between two ticks of a busy reactor");
        });
    }

    // How long the yield loop below yields at most, waiting for a 1 ms wait to complete.
    private const int YieldBoundMs = 1_000;

    private static void RegisterYieldLoop(Runner runner)
    {
        // A yield is a post. DrainPostQ dequeues until the queue is empty, so the continuation a yield posts from a posted
        // continuation is run by the same drain: a handler that yields in a loop, to let the reactor's other work in, never
        // lets the pass end. No completion is reaped, no ticker runs, and nothing the loop drains before its posts (flushes,
        // recycles, ring ops handed over) is looked at until the loop ends - a loop that waits for one of those never does.
        runner.Pending("loop: a handler that yields in a loop lets the reactor's completions and tickers in between", () =>
        {
            string verdict = OnReactor.Run(async r =>
            {
                int ticks = 0;
                r.AddTicker(() => ticks++);   // from OnStart, where a ticker is added

                var fired = new StrongBox<bool>();
                _ = MarkWhenDone(new RingTimer(r).DelayAsync(1), fired);

                long start = Stopwatch.GetTimestamp();
                long yields = 0;
                while (!fired.Value && Stopwatch.GetElapsedTime(start).TotalMilliseconds < YieldBoundMs)
                {
                    await ReactorSwitch.Yield(r);
                    yields++;
                }

                double ms = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                return fired.Value
                    ? "fired"
                    : $"after {ms:F0} ms and {yields} yields a 1 ms wait had not completed and the {Reactor.TickMs} ms ticker "
                      + $"had run {ticks} times: the yields never let the loop reach the kernel";
            });

            Assert.Equal("fired", verdict);
        }, because: "#532: DrainPostQ drains until the queue is empty, so a yield made from a posted continuation runs in the "
                    + "same drain and a loop of yields never returns to io_uring_enter: completions, tickers and the stop wait for it",
           failsWith: "never let the loop reach the kernel");
    }

    private static async Task MarkWhenDone(ValueTask<int> wait, StrongBox<bool> done)
    {
        await wait;
        done.Value = true;
    }

    // RingEntries 4 is a completion queue of 8. Since Linux 6.13 a wait runs at most 20 deferred completions per enter, so
    // the expiries below overflow it at every enter for a while, and the wake poll's own completion, queued behind them,
    // finds the queue full: the kernel ends the multishot poll and posts its last completion without F_MORE.
    private const int StormWaits = 256;
    private const int LatencySamples = 8;
    private const int PromptMs = 50;   // a live wake answers in well under a millisecond; a dead one waits for a tick, up to 250

    private static void RegisterWakeAfterOverflow(Runner runner)
    {
        runner.Test("loop: a wake poll the kernel ended on a full completion queue is armed again: a post from another thread still wakes the reactor at once", () =>
        {
            (int port, Reactor reactor, _) = TestServer.StartConfigured(Handlers.Raw, new ServerConfig
            {
                RingEntries = 4,
                RecvBufferSize = 4096,
                RecvSlots = 64,
                Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
            });

            string fdinfo = $"/proc/self/fdinfo/{RingOf(reactor).Fd}";
            ulong wakeTag = (4UL << 56) | (uint)WakeFdOf(reactor);   // Tag(KindWake, 0, _wakeFd)

            // Control: before the storm a post from another thread is answered at once, or the bound says nothing here.
            double[] before = PostLatencies(reactor);
            Assert.True(before.Max() < PromptMs,
                $"control: before the storm posts took up to {before.Max():F1} ms to run, so the bound cannot tell a dead wake");

            var storm = new Storm();
            using var armed = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim();
            reactor.ScheduleOnReactor(_ =>
            {
                for (int i = 0; i < StormWaits; i++)
                {
                    _ = WatchOverflow(new RingTimer(reactor).DelayAsync(1), storm, fdinfo, wakeTag);
                }
                armed.Set();
                release.Wait(5_000);   // held, so the expiries wait in the kernel for the next enter
            }, null);

            Assert.True(armed.Wait(5_000), "the reactor never ran the post that arms the waits");
            Thread.Sleep(20);                                  // they all expire meanwhile
            reactor.ScheduleOnReactor(static _ => { }, null);  // and this writes the eventfd behind them
            release.Set();

            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref storm.Completed) == StormWaits, 10_000),
                $"{Volatile.Read(ref storm.Completed)} of the {StormWaits} waits completed");
            Assert.True(Volatile.Read(ref storm.Expired) == StormWaits,
                $"{StormWaits - Volatile.Read(ref storm.Expired)} waits completed with something other than ETIME");
            if (!Volatile.Read(ref storm.WakeEnded))
            {
                throw new SkipException("the kernel never ended the wake poll on the full completion queue here, so there was nothing to arm again");
            }

            Thread.Sleep(2 * Reactor.TickMs);   // the overflow drained, the reactor parked again
            double[] after = PostLatencies(reactor);
            Assert.True(after.Max() < PromptMs,
                $"once the kernel had ended the wake poll, posts from another thread took {string.Join(", ", after.Select(ms => ms.ToString("F1", CultureInfo.InvariantCulture)))} ms "
                + "to run: the wake was not armed again, and they waited for a tick");

            (int status, _) = Client.Get(port, "/");
            Assert.Equal(200, status);
        });
    }

    private sealed class Storm
    {
        public int Completed;
        public int Expired;
        public bool WakeEnded;
    }

    // On the reactor, as each expiry is dispatched: whether the wake poll's last completion, without F_MORE, is in the
    // ring or behind it in the kernel's overflow list yet.
    private static async Task WatchOverflow(ValueTask<int> wait, Storm storm, string fdinfo, ulong wakeTag)
    {
        int result = await wait;
        if (!storm.WakeEnded)
        {
            storm.WakeEnded = WakeEndedIn(File.ReadAllText(fdinfo), wakeTag);
        }
        if (RingTimer.Expired(result))
        {
            Interlocked.Increment(ref storm.Expired);
        }
        Interlocked.Increment(ref storm.Completed);
    }

    // fdinfo lists the completion queue ("user_data:N, res:R, flag:F") and the overflow list ("user_data=N, res=R, flags=F").
    private static bool WakeEndedIn(string fdinfo, ulong wakeTag)
    {
        string tag = wakeTag.ToString(CultureInfo.InvariantCulture);
        foreach (string line in fdinfo.Split('\n'))
        {
            if (line.Contains("opcode", StringComparison.Ordinal))
            {
                continue;   // a submission queued, whose flags are not a completion's
            }

            string[] fields = line.Replace(':', '=').Split([',', ' ', '\t'], StringSplitOptions.RemoveEmptyEntries);
            if (!fields.Any(f => f == $"user_data={tag}"))
            {
                continue;
            }

            string? flags = fields.FirstOrDefault(f => f.StartsWith("flags=", StringComparison.Ordinal) || f.StartsWith("flag=", StringComparison.Ordinal));
            if (flags is not null && (uint.Parse(flags[(flags.IndexOf('=') + 1)..], NumberStyles.HexNumber, CultureInfo.InvariantCulture) & 2) == 0)
            {
                return true;   // IORING_CQE_F_MORE clear: the multishot poll is over
            }
        }
        return false;
    }

    // From this thread, each at a moment the reactor is parked: how long a post takes to run.
    private static double[] PostLatencies(Reactor reactor)
    {
        var random = new Random(7);
        var latencies = new double[LatencySamples];
        for (int i = 0; i < LatencySamples; i++)
        {
            Thread.Sleep(random.Next(20, 120));
            using var ran = new ManualResetEventSlim();
            long ranAt = 0;
            long posted = Stopwatch.GetTimestamp();
            reactor.ScheduleOnReactor(_ =>
            {
                Volatile.Write(ref ranAt, Stopwatch.GetTimestamp());
                ran.Set();
            }, null);
            Assert.True(ran.Wait(5_000), "a post from another thread never ran");
            latencies[i] = Stopwatch.GetElapsedTime(posted, Volatile.Read(ref ranAt)).TotalMilliseconds;
        }
        return latencies;
    }

    private const int Signals = 20;
    private const int SIGWINCH = 28;

    private static void RegisterSignal(Runner runner)
    {
        // Until #220 the loop never matched -EINTR, so the first signal that interrupted a reactor's wait ended it, and the
        // process went on reporting healthy. SyscallErrnoTests guards the wrapper's errno; this is the loop, end to end.
        runner.Test("loop: signals delivered to the reactor thread while it waits interrupt the wait, and the reactor goes on", () =>
        {
            if (!OperatingSystem.IsLinux())
            {
                throw new SkipException("tgkill and /proc are Linux's");
            }

            int tid = 0;
            (int port, Reactor reactor, Thread thread) = TestServer.StartConfigured(Handlers.Raw, new ServerConfig
            {
                RecvBufferSize = 4096,
                RecvSlots = 64,
                Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
            }, onStart: _ => tid = gettid());

            // With a handler installed the signal interrupts the wait; ignored, as SIGWINCH is by default, it would not.
            using var handled = PosixSignalRegistration.Create(PosixSignal.SIGWINCH, static _ => { });

            int passes = 0;
            for (int i = 0; i < Signals; i++)
            {
                Thread.Sleep(5);   // so the pass a signal brings reads a later millisecond than the one before
                SpinWait.SpinUntil(() => ParkedInEnter(tid) || !thread.IsAlive, 2_000);
                Assert.True(thread.IsAlive, $"the reactor ended after {i} of the signals");
                Assert.True(ParkedInEnter(tid), "the reactor was never seen parked in io_uring_enter");
                long before = NowMsOf(reactor);
                Assert.True(tgkill(Environment.ProcessId, tid, SIGWINCH) == 0, $"tgkill failed: {Marshal.GetLastPInvokeError()}");
                if (SpinWait.SpinUntil(() => NowMsOf(reactor) != before, 20))
                {
                    passes++;
                }
            }

            Assert.True(thread.IsAlive, "a signal ended the reactor");
            (int status, string body) = Client.Get(port, "/");
            Assert.Equal(200, status);
            Assert.Equal("ok", body);

            // Vacuity: an idle reactor runs a pass only at its tick, every 250 ms, so a pass within 20 ms of each signal is the
            // interrupted wait's. A kernel that restarted the wait instead would show a few, the ticks that fell in a window.
            Assert.True(passes >= Signals * 3 / 4, $"only {passes} of {Signals} signals were followed by a pass: the waits were not interrupted, so nothing was tested");
        }, skip: !File.Exists("/proc/self/syscall"));
    }

    private static bool ParkedInEnter(int tid)
    {
        try
        {
            return File.ReadAllText($"/proc/self/task/{tid}/syscall").StartsWith("426 ", StringComparison.Ordinal);   // io_uring_enter
        }
        catch (IOException)
        {
            return false;
        }
    }

    private static void RegisterThrowingTicker(Runner runner)
    {
        runner.Test("loop: a ticker that throws is reported and runs again at each tick, and so do the tickers after it", () =>
        {
            int thrown = 0, after = 0;
            (int port, _, Thread thread) = TestServer.StartConfigured(Handlers.Raw, new ServerConfig
            {
                RecvBufferSize = 4096,
                RecvSlots = 64,
                Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
            }, onStart: r =>
            {
                r.AddTicker(() =>
                {
                    Interlocked.Increment(ref thrown);
                    throw new InvalidOperationException("a ticker that throws, on purpose");
                });
                r.AddTicker(() => Interlocked.Increment(ref after));
            });

            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref thrown) >= 4 && Volatile.Read(ref after) >= 4, 5_000),
                $"in 5 s the throwing ticker ran {Volatile.Read(ref thrown)} times and the one after it {Volatile.Read(ref after)}");
            Assert.True(Math.Abs(Volatile.Read(ref thrown) - Volatile.Read(ref after)) <= 1,
                $"the ticker after the throwing one ran {Volatile.Read(ref after)} times to its {Volatile.Read(ref thrown)}: a throw skipped it");
            Assert.True(thread.IsAlive, "a ticker that throws ended the reactor");

            (int status, _) = Client.Get(port, "/");
            Assert.Equal(200, status);
        });
    }

    private static void RegisterThrowingCompletion(Runner runner)
    {
        // A posted callback, a ticker, a stopper, a datagram handler and a connection handler that throw are each caught
        // and reported, and the reactor goes on. A ring op's completion is the client's code as well: one that throws - a
        // custom client's IRingCompletion, or a continuation hung on a RingOpSource by hand - used to unwind the loop from
        // the dispatch (OnClientCompletion), and the reactor ended, by OnFault, with every connection it had, or on a bare
        // thread without OnFault the process did (#671).
        runner.Test("loop: a ring op's completion that throws is caught as a post that throws is, and the reactor goes on serving", () =>
        {
            Exception? fault = null;
            (int port, Reactor reactor, Thread thread) = TestServer.StartConfigured(Handlers.Raw, new ServerConfig
            {
                RecvBufferSize = 4096,
                RecvSlots = 64,
                Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
            }, onStart: r => r.OnFault = (_, e) => fault = e);

            var completion = new ThrowingCompletion();
            reactor.SubmitTimeout(1_000_000, completion);   // 1 ms, handed over from this thread
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref completion.Called), 5_000), "the completion was never called");
            Thread.Sleep(100);

            Assert.True(fault is null && thread.IsAlive,
                $"a completion that threw ended the reactor{(fault is null ? "" : $", by OnFault: {fault.GetType().Name}: {fault.Message}")}");
            (int status, _) = Client.Get(port, "/");
            Assert.Equal(200, status);
        });
    }

    private const int BatchWaits = 8;

    private static void RegisterThrowingCompletionInBatch(Runner runner)
    {
        // The throw ends that one call and nothing else: what the same enter reaped after it is dispatched as ever, and the
        // throw is reported with what was thrown.
        runner.Test("loop: a ring op's completion that throws is reported, and the completions reaped in the same batch after it are dispatched", () =>
        {
            using var stderr = new StderrCapture();
            var throwing = new ThrowingCompletion();
            string verdict = OnReactor.Run(async r =>
            {
                var order = new List<string>();
                var batches = new List<uint>();
                throwing.Seen = () =>
                {
                    order.Add("throwing");
                    batches.Add(RingOf(r).CqReady());
                };

                // Submitted together. The first ends at 1 ms and holds the reactor while the others end, the throwing one
                // first, so the next enter reaps them all at once: a batch is what one enter brings (DEFER_TASKRUN).
                ValueTask<int> holder = new RingTimer(r).DelayAsync(1);
                r.SubmitTimeout(4_000_000, throwing);
                Task<int>[] waits = Enumerable.Range(0, BatchWaits)
                    .Select(_ => Reaped(new RingTimer(r).DelayAsync(5), r, order, batches)).ToArray();

                await holder;
                Thread.Sleep(20);

                int[] results = await Task.WhenAll(waits);
                bool oneBatch = batches.Distinct().Count() == 1 && batches[0] >= BatchWaits + 1;   // a connection's may be in it too
                return $"{string.Join(",", order.Distinct())}, {(oneBatch ? "in one batch" : $"in batches of {string.Join(",", batches)}")}, "
                       + $"waits ended {string.Join(",", results.Distinct())}";
            }, timeoutMs: 5_000);

            // The throwing one first, then every wait, all dispatched while the CQ held them all: one batch, after the throw.
            Assert.Equal($"throwing,wait, in one batch, waits ended {RingTimer.ETime}", verdict);
            Assert.True(stderr.Text.Contains("[r0] ring op completion threw: System.InvalidOperationException: a completion that throws, on purpose"),
                $"the throw was not reported as a post's is: [{stderr.Text}]");
        });
    }

    private static async Task<int> Reaped(ValueTask<int> wait, Reactor r, List<string> order, List<uint> batches)
    {
        int result = await wait;
        order.Add("wait");
        batches.Add(RingOf(r).CqReady());   // the batch's: the head moves past it once all of it is dispatched
        return result;
    }

    private static void RegisterThrowingContinuation(Runner runner)
    {
        // The other way a completion throws: RingOpSource.Complete resumes what waits on it inline, and a continuation hung
        // on its value task by hand, rather than awaited, throws through it. The source was disarmed before the call, so it
        // takes its next op.
        runner.Test("loop: a continuation hung by hand on a RingOpSource that throws is caught as well, and the source takes its next op", () =>
        {
            using var stderr = new StderrCapture();
            string verdict = OnReactor.Run(async r =>
            {
                var source = new RingOpSource();
                int ran = 0;
                source.Prepare().GetAwaiter().UnsafeOnCompleted(() =>
                {
                    ran++;
                    throw new InvalidOperationException("a continuation that throws, on purpose");
                });
                r.SubmitTimeout(1_000_000, source);

                await new RingTimer(r).DelayAsync(20);   // the throw is dispatched meanwhile

                ValueTask<int> next = source.Prepare();
                r.SubmitTimeout(1_000_000, source);
                return $"ran {ran}, next ended {await next}";
            }, timeoutMs: 5_000);

            Assert.Equal($"ran 1, next ended {RingTimer.ETime}", verdict);
            Assert.True(stderr.Text.Contains("ring op completion threw: System.InvalidOperationException: a continuation that throws, on purpose"),
                $"the throw was not reported: [{stderr.Text}]");
        });
    }

    private const int ECANCELED = 125;

    private static void RegisterThrowingCancelAtStop(Runner runner)
    {
        // An op handed over before the stop and taken after it is cancelled by the loop's own drain (DrainRemoteOps), with
        // -ECANCELED, a result a completion that throws on errors throws on. That throw must not make the stop a fault:
        // OnFault would hear of one, and on a bare thread the process would end.
        runner.Test("loop: a ring op handed over before a stop, whose completion throws as the stop cancels it, leaves the stop a stop: no fault, and Run returns", () =>
        {
            using var stderr = new StderrCapture();
            Exception? fault = null;
            var reactor = new Reactor(0, new ServerConfig { ReactorCount = 1, Tcp = null, Udp = null })
            {
                OnFault = (_, e) => fault = e,
            };
            var thread = new Thread(reactor.Run) { IsBackground = true };
            thread.Start();
            try
            {
                var parked = new StrongBox<int>(1);
                var throwing = new ThrowingCompletion();
                using var held = new ManualResetEventSlim();
                using var release = new ManualResetEventSlim();
                reactor.ScheduleOnReactor(_ =>
                {
                    // A wait in the table keeps the stop's first pass from ending the loop, so the next pass drains the op below.
                    _ = Store(new RingTimer(reactor).DelayAsync(600_000), parked);
                    held.Set();
                    release.Wait(5_000);
                }, null);
                Assert.True(held.Wait(5_000), "the reactor never ran the post");

                reactor.SubmitTimeout(600_000_000_000, throwing);   // handed over while the reactor is held: queued, not taken
                reactor.Stop();
                release.Set();

                Assert.True(thread.Join(5_000), "the reactor did not stop");
                Assert.True(fault is null, $"the stop ended as a fault: OnFault was told {fault?.GetType().Name}: {fault?.Message}");
                Assert.True(throwing.Calls == 1 && throwing.Result == -ECANCELED && throwing.On == reactor,
                    $"the op handed over was not cancelled once by the reactor's drain: {throwing.Calls} calls, result {throwing.Result}, "
                    + $"on {(throwing.On == reactor ? "the reactor" : "another thread")}");
                Assert.Equal(-ECANCELED, parked.Value);
                Assert.True(stderr.Text.Contains("ring op completion threw: System.InvalidOperationException: a completion that throws, on purpose"),
                    $"the throw was not reported: [{stderr.Text}]");
            }
            finally
            {
                reactor.Stop();   // a no-op once it has stopped; otherwise a check failed before the stop
                thread.Join(5_000);
            }
        });
    }

    private static async Task Store(ValueTask<int> wait, StrongBox<int> result) => result.Value = await wait;

    private static void RegisterThrowingCancelAfterStop(Runner runner)
    {
        // With nothing in the table and no connection, the stop's first pass ends the loop, and an op handed over that the
        // reactor never took is cancelled from the teardown, on the thread pool (DrainStoppedOps). A throw there would be
        // an unhandled exception, which ends the process, OnFault or not: without the guard this test ends the run.
        runner.Test("loop: a ring op handed over to a reactor that stops before taking it, whose completion throws as it is cancelled on the thread pool, ends nothing", () =>
        {
            using var stderr = new StderrCapture();
            Exception? fault = null;
            var reactor = new Reactor(0, new ServerConfig { ReactorCount = 1, Tcp = null, Udp = null })
            {
                OnFault = (_, e) => fault = e,
            };
            var thread = new Thread(reactor.Run) { IsBackground = true };
            thread.Start();
            try
            {
                var throwing = new ThrowingCompletion();
                using var held = new ManualResetEventSlim();
                using var release = new ManualResetEventSlim();
                reactor.ScheduleOnReactor(_ =>
                {
                    held.Set();
                    release.Wait(5_000);
                }, null);
                Assert.True(held.Wait(5_000), "the reactor never ran the post");

                reactor.SubmitTimeout(600_000_000_000, throwing);
                reactor.Stop();
                release.Set();

                Assert.True(thread.Join(5_000), "the reactor did not stop");
                Assert.True(SpinWait.SpinUntil(() => stderr.Text.Contains("ring op completion threw"), 5_000),
                    $"the op the reactor never took was not cancelled, or its throw not reported: [{stderr.Text}]");
                Assert.True(fault is null, $"the stop ended as a fault: OnFault was told {fault?.GetType().Name}: {fault?.Message}");
                Assert.True(throwing.Calls == 1 && throwing.Result == -ECANCELED && throwing.On is null && throwing.OnThreadPool,
                    $"the op was not cancelled once from the teardown, on the thread pool: {throwing.Calls} calls, result {throwing.Result}, "
                    + $"{(throwing.On is null ? "off" : "on")} a reactor, {(throwing.OnThreadPool ? "on" : "off")} the pool");
            }
            finally
            {
                reactor.Stop();
                thread.Join(5_000);
            }
        });
    }

    private sealed class ThrowingCompletion : IRingCompletion
    {
        public bool Called;
        public int Calls;
        public int Result;
        public Reactor? On;
        public bool OnThreadPool;
        public Action? Seen;

        public void Complete(int result)
        {
            Result = result;
            On = Reactor.Current;
            OnThreadPool = Thread.CurrentThread.IsThreadPoolThread;
            Seen?.Invoke();
            Interlocked.Increment(ref Calls);
            Volatile.Write(ref Called, true);
            throw new InvalidOperationException("a completion that throws, on purpose");
        }
    }

    /// <summary>What is written to stderr while it is held, from any thread, and not passed on; the original is back once it is disposed.</summary>
    private sealed class StderrCapture : TextWriter
    {
        private readonly TextWriter _original = Console.Error;
        private readonly StringBuilder _text = new();

        public StderrCapture() => Console.SetError(this);

        public override Encoding Encoding => Encoding.UTF8;

        public string Text
        {
            get
            {
                lock (_text)
                {
                    return _text.ToString();
                }
            }
        }

        public override void Write(char value)
        {
            lock (_text)
            {
                _text.Append(value);
            }
        }

        public override void Write(string? value)
        {
            lock (_text)
            {
                _text.Append(value);
            }
        }

        public override void Write(char[] buffer, int index, int count)
        {
            lock (_text)
            {
                _text.Append(buffer, index, count);
            }
        }

        protected override void Dispose(bool disposing)
        {
            Console.SetError(_original);
            base.Dispose(disposing);
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ring")]
    private static extern ref Ring RingOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_wakeFd")]
    private static extern ref int WakeFdOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "NowMs")]
    private static extern ref long NowMsField(Reactor reactor);

    private static long NowMsOf(Reactor reactor) => Volatile.Read(ref NowMsField(reactor));

    [DllImport("libc")]
    private static extern int gettid();

    [DllImport("libc", SetLastError = true)]
    private static extern int tgkill(int tgid, int tid, int sig);
}
