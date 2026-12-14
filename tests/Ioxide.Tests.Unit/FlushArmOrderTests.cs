using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// The flush's arm comes last: ArmFlush writes the length, the vectored flag and the iovec, and only then sets _flushArmed
/// 0 to 1, so whoever takes a flush finds it whole. These tests are about what the order changes, on a reactor that never
/// runs: a flush refused as already armed, a flush whose iovec can't be built, a close that lands between the guard and
/// the arm, and a flush taken by another thread the moment it is armed, which finds it whole.
/// </summary>
internal static unsafe class FlushArmOrderTests
{
    private const int SendMs = 500;

    public static void Register(Runner runner)
    {
        foreach (WriteOverflowStrategy mode in new[] { WriteOverflowStrategy.Segmented, WriteOverflowStrategy.Grow })
        {
            // "Already armed" can only be reached once something has let go of the guard while the kernel still has a
            // flush, which nothing does today: the throw is what is left to stop the second flush. It comes before
            // anything of the flush in flight is written over: its length and, spilled, its iovec, which the reactor
            // reads again for the rest of a partial send.
            runner.Test($"arm order: a flush refused as already armed leaves the flush the kernel has as it was ({mode})", () =>
            {
                (TcpConnection conn, _) = InFlight(mode);
                Shape before = ShapeOf(conn);

                InProgressOf(conn) = 0;   // the guard let go of with the flush still the kernel's
                conn.Write(new byte[10]);
                Assert.Throws<InvalidOperationException>(() => _ = conn.FlushAsync(), "already armed");

                Shape after = ShapeOf(conn);
                Assert.True(after == before, $"the flush refused rewrote the one in flight: {before} became {after}");
                conn.Dispose();
            });

            // The refused flush readies its listener (OnParking) before its check, which resets the value task the flush
            // in flight is waited on through. With the connection's own listener, or an adapter's, that caller is never
            // resumed. A check of _flushArmed ahead of OnParking would keep both this and the one above.
            runner.Pending($"arm order: a flush refused as already armed leaves the caller of the flush in flight to be resumed ({mode})", () =>
            {
                (TcpConnection conn, ValueTask first) = InFlight(mode);
                bool resumed = false;
                first.GetAwaiter().UnsafeOnCompleted(() => resumed = true);

                InProgressOf(conn) = 0;
                conn.Write(new byte[10]);
                Assert.Throws<InvalidOperationException>(() => _ = conn.FlushAsync(), "already armed");

                conn.CompleteFlush();   // the kernel is done with the first
                Assert.True(resumed, "the caller of the flush in flight was never resumed once its send completed");
                conn.Dispose();
            }, because: "#801: the refused flush readies its listener (OnParking) before it is refused",
               failsWith: "never resumed");
        }

        // BuildIovec is the one call in ArmFlush that can throw - NativeMemory.AlignedAlloc throws OutOfMemoryException -
        // and it runs between the guard and the arm. A throw there leaves the guard taken and
        // nothing armed: the sweep times only an armed flush and skips the read clock of one in progress, and a close
        // releases only an armed flush, so nothing ends it (IFlushListener.OnParking's remarks name that state). Either
        // is fine: the throw lets go of the guard, so the connection can flush again, or a clock ends it. A null iovec
        // under a capacity that says it is big enough makes the build throw here, in place of an allocation that fails.
        runner.Test("arm order: a flush whose iovec could not be built lets go of its guard, or is ended by the send clock", () =>
        {
            Reactor reactor = NeverRunning();
            var conn = new TcpConnection(reactor, -1, 64, 8, WriteOverflowStrategy.Segmented);
            conn.InitRefs();
            Track(reactor, conn);
            try
            {
                conn.Write(new byte[100]);   // spilled past the 64-byte slab: the flush is a SENDMSG
                IovCapOf(conn) = 8;
                Assert.Throws<NullReferenceException>(() => _ = conn.FlushAsync());

                if (conn.FlushOutstanding)
                {
                    conn.FlushArmedMs = Native.MonotonicMs - 20 * SendMs;   // its time long past the send timeout
                    Sweep(reactor);
                    Assert.True(conn.SweepClosed,
                        $"the sweep left a flush that threw while it was being built (armed: {conn.FlushArmed}): nothing ends it");
                    Assert.True(!conn.FlushOutstanding, "the close left the guard taken: every write refused, a write shutdown deferred for good");
                }
                else
                {
                    IovCapOf(conn) = 0;   // the next build allocates
                    ValueTask again = conn.FlushAsync();
                    Assert.True(!again.IsCompleted && conn.TryClaimFlush(), "the connection could not flush again after the throw");
                    Assert.Equal(100, conn.WriteInFlight);
                    conn.CompleteFlush();
                    Assert.True(again.IsCompleted, "the flush after the throw was never completed");
                }
            }
            finally
            {
                Untrack(reactor, conn);
                conn.Dispose();
            }
        });

        // Control, passes on both orders: the close lands between the guard and the arm - from the listener's OnParking,
        // which runs there - so the close finds nothing armed and the arm's own recovery has to answer it, once. Spilled,
        // so the iovec is built in the window too.
        foreach (WriteOverflowStrategy mode in new[] { WriteOverflowStrategy.Segmented, WriteOverflowStrategy.Grow })
        {
            runner.Test($"arm order: a close between a flush's guard and its arm is answered once, by the arm's own recovery ({mode})", () =>
            {
                Reactor reactor = NeverRunning();
                var conn = new TcpConnection(reactor, -1, 64, 8, mode);
                var listener = new ClosingListener(conn);
                conn.Write(new byte[100]);

                Assert.True(!conn.TryFlushOrPark(listener), "the flush was over before it armed");
                Assert.Equal(1, listener.Done);
                Assert.True(!conn.FlushArmed && !conn.FlushOutstanding, "the flush was left in progress past the close");
                Assert.True(conn.TryFlushOrPark(listener), "a flush on the closed connection waited");
                DrainFlushQ(reactor);   // its entry names slot -1, as a closed connection's finds nothing
                Assert.Equal(1, listener.Done);
                conn.Dispose();
            });
        }

        // Whoever takes an armed flush, the reactor its queue entry reaches, finds it whole: its length, and spilled, the
        // SENDMSG flag and every iovec entry. A thread takes each flush the moment it is armed, while this one flushes, as the
        // reactor's own thread, a connection in no table, so its queue entries go nowhere and that thread takes everything.
        runner.Test("arm order: whoever takes an armed flush finds it whole", () => TakenWhole(largest: 60, flushes: 300_000));
        runner.Test("arm order: whoever takes an armed flush that spilled finds its iovec whole", () => TakenWhole(largest: 400, flushes: 200_000));

        // Control, passes on both orders: the window is the guard's, so a flush asked for in it is refused, having touched
        // nothing, and the one in it goes on whole.
        runner.Test("arm order: a flush asked for while another is between its guard and its arm is refused, touching nothing", () =>
        {
            Reactor reactor = NeverRunning();
            var conn = new TcpConnection(reactor, -1, 64, 8, WriteOverflowStrategy.Segmented);
            var listener = new ReenteringListener(conn);
            conn.Write(new byte[100]);

            Assert.True(!conn.TryFlushOrPark(listener), "the flush did not park");
            Assert.True(listener.Refused, "an application flush in the window was not refused as in progress");
            Assert.Equal(100, conn.WriteInFlight);
            Assert.True(conn.FlushVectored, "the flush in the window lost its segments");
            Assert.True(conn.TryClaimFlush(), "the flush in the window was not armed for the reactor to claim");
            conn.CompleteFlush();
            Assert.Equal(1, listener.Done);
            DrainFlushQ(reactor);
            conn.Dispose();
        });
    }

    // Flushes of 1 to largest - 1 bytes on a 64-byte slab, Segmented: past the slab they spill, and go by SENDMSG. The two
    // threads spin at each other, so on one CPU they meet only when one is preempted.
    private static void TakenWhole(int largest, int flushes)
    {
        if (Environment.ProcessorCount < 2)
        {
            throw new SkipException($"{Environment.ProcessorCount} CPU: a taker and a flusher on one CPU meet only when one is preempted");
        }

        const int Slab = 64;
        Reactor reactor = NeverRunning();
        var conn = new TcpConnection(reactor, -1, Slab, 8, WriteOverflowStrategy.Segmented);
        conn.InitRefs();
        long taken = 0, spilled = 0;
        string? wrong = null;
        int expected = 0;
        bool over = false;
        var taker = new Thread(() =>
        {
            // A throw here would end the process: it is reported as the test's failure instead.
            try
            {
                while (!Volatile.Read(ref over))
                {
                    if (!conn.TryClaimFlush())
                    {
                        continue;
                    }
                    int want = Volatile.Read(ref expected);
                    int inFlight = conn.WriteInFlight;
                    bool vectored = conn.FlushVectored;
                    long sum = 0;
                    int entries = 0;
                    if (vectored)
                    {
                        Native.msghdr* msg = conn.MsgHdr;
                        entries = (int)msg->msg_iovlen;
                        for (int i = 0; i < entries; i++)
                        {
                            sum += (long)msg->msg_iov[i].iov_len;
                        }
                        spilled++;
                    }
                    if (inFlight != want || vectored != (want > Slab) || (vectored && (sum != want || entries != 1 + OvCountOf(conn))))
                    {
                        Volatile.Write(ref wrong, wrong ?? $"flush {taken} of {want} bytes: {inFlight} in flight, vectored {vectored}, {entries} iovec entries of {sum} bytes");
                    }
                    taken++;
                    conn.CompleteFlush();
                }
            }
            catch (Exception e)
            {
                Volatile.Write(ref wrong, wrong ?? $"the taker threw at flush {taken}: {e.GetType().Name}: {e.Message}");
            }
        }) { IsBackground = true, Name = "test-taker" };
        taker.Start();
        ThreadOf(reactor) = Environment.CurrentManagedThreadId;   // its own queue entries go nowhere: the taker is all
        var random = new Random(3);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            for (int i = 0; i < flushes && Volatile.Read(ref wrong) is null && clock.ElapsedMilliseconds < 10_000; i++)
            {
                int n = random.Next(1, largest);
                Volatile.Write(ref expected, n);
                conn.Write(new byte[n]);
                ValueTask flush = conn.FlushAsync();
                var spin = new SpinWait();
                while (!flush.IsCompleted && Volatile.Read(ref wrong) is null)
                {
                    spin.SpinOnce(-1);
                }
                if (flush.IsCompleted)
                {
                    flush.GetAwaiter().GetResult();
                }
            }
        }
        finally
        {
            Volatile.Write(ref over, true);
            taker.Join();
            conn.Dispose();
        }
        Assert.True(wrong is null, wrong ?? "");
        Assert.True(taken > 0, "nothing was taken");
        Assert.True(largest <= Slab || spilled > 1_000, $"only {spilled} of {taken} flushes spilled");
    }

    // A flush of 100 bytes the kernel has, on a 64-byte slab: spilled into a segment under Segmented, which has sent 70 of
    // them and will be resubmitted from where the iovec now starts; the slab grown to 128 under Grow.
    private static (TcpConnection Conn, ValueTask First) InFlight(WriteOverflowStrategy mode)
    {
        var conn = new TcpConnection(NeverRunning(), -1, 64, 8, mode);
        conn.Write(new byte[100]);
        ValueTask first = conn.FlushAsync();
        Assert.True(!first.IsCompleted, "the flush did not park");
        Assert.True(conn.TryClaimFlush(), "the flush was not armed for the reactor to claim");
        if (mode == WriteOverflowStrategy.Segmented)
        {
            Assert.True(conn.FlushVectored, "a flush past the slab is not vectored");
            conn.AdvanceIov(70);
        }
        return (conn, first);
    }

    // What the reactor reads of a flush in flight to finish it: its length, whether it is vectored, and where the iovec
    // the next part goes out from begins and how long it is.
    private readonly record struct Shape(int InFlight, bool Vectored, int IovIndex, long IovAt, ulong IovLen);

    private static Shape ShapeOf(TcpConnection conn)
    {
        Native.msghdr* msg = conn.MsgHdr;
        return new Shape(conn.WriteInFlight, conn.FlushVectored, IovIndexOf(conn),
            msg == null ? 0 : (long)msg->msg_iov, msg == null ? 0 : (ulong)msg->msg_iovlen);
    }

    private static Reactor NeverRunning() => new(0, new ServerConfig
    {
        ReactorCount = 1,
        Tcp = new TcpOptions { SendTimeoutMs = SendMs, ReadTimeoutMs = 0 },
        Udp = null,
    });

    // Closes its connection from where a listener readies its value task: past the guard, before the arm.
    private sealed class ClosingListener(TcpConnection conn) : IFlushListener
    {
        public int Done;

        public void OnParking() => conn.MarkClosed();

        public void OnFlushDone() => Done++;
    }

    // Asks for another flush from inside the window, which is refused.
    private sealed class ReenteringListener(TcpConnection conn) : IFlushListener
    {
        public int Done;
        public bool Refused;

        public void OnParking()
        {
            try
            {
                _ = conn.FlushAsync();
            }
            catch (InvalidOperationException e) when (e.Message.Contains("already in progress"))
            {
                Refused = true;
            }
        }

        public void OnFlushDone() => Done++;
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushInProgress")]
    private static extern ref int InProgressOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ovCount")]
    private static extern ref int OvCountOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_reactorThreadId")]
    private static extern ref int ThreadOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_iovCap")]
    private static extern ref int IovCapOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_sendIovIndex")]
    private static extern ref int IovIndexOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Track")]
    private static extern void Track(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Untrack")]
    private static extern void Untrack(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "TcpSweep")]
    private static extern void Sweep(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainFlushQ")]
    private static extern void DrainFlushQ(Reactor reactor);
}
