using System.Collections.Concurrent;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// The clocks on a TCP connection's lifecycle: a connection waiting on a silent peer is reaped, and
/// so is one whose send the peer stopped draining.
/// </summary>
/// <remarks>
/// Rides the reactor's existing ~250 ms ticker rather than arming anything of its own, which is
/// what <see cref="ioxide.tls.TlsService"/> does for handshakes and the QUIC transport does for
/// idle connections. Second-scale timeouts do not need better granularity than that.
/// </remarks>
public sealed unsafe partial class Reactor
{
    private readonly int _readTimeoutMs;
    private readonly int _sendTimeoutMs;

    /// <summary>
    /// Native.MonotonicMs, refreshed once per loop pass rather than read per completion.
    ///
    /// The stamps this feeds are read by a sweep that runs four times a second, so a clock good to
    /// one batch of completions is far finer than anything that consumes it - while reading the
    /// real one per CQE put a vDSO call on both the recv and the send hot path, three per request,
    /// and measured as a 4-9% throughput cost on the small-response samples.
    /// </summary>
    internal long NowMs = Native.MonotonicMs;

    // Connections whose write shutdown waits for a flush (TcpConnection.ShutdownWrite), (gen << 32) | slot.
    // Added on the reactor thread by ShutdownWrite; nearly always empty, as a handler that awaits its last flush never
    // defers one.
    private readonly ConcurrentQueue<ulong> _deferredWriteShutdowns = new();

    internal void DeferWriteShutdown(int slot, int gen)
        => _deferredWriteShutdowns.Enqueue(((ulong)(ushort)gen << 32) | (uint)slot);

    // One look at each per tick: one whose flush is still in flight waits for the next. A connection that
    // is gone was torn down by the reactor, which leaves nothing to shut down.
    private void RunDeferredWriteShutdowns()
    {
        for (int left = _deferredWriteShutdowns.Count; left > 0 && _deferredWriteShutdowns.TryDequeue(out ulong packed); left--)
        {
            TcpConnection? conn = ConnAt((int)(uint)packed, (ushort)(packed >> 32));
            if (conn != null && !conn.RunDeferredWriteShutdown())
            {
                _deferredWriteShutdowns.Enqueue(packed);
            }
        }
    }

    /// <summary>
    /// What TCP needs from every tick, and a pass over the connection table when something on a
    /// connection needs one. Runs on the reactor thread from the ticker, so it owns the table outright
    /// and can touch a connection directly.
    /// </summary>
    /// <remarks>
    /// The pass is over this reactor's own connections, as many slots as it has held at once, and made
    /// only when something on one needs it: one of the two clocks, accept balancing's count of the quiet
    /// ones (CountQuiet), or a parked recv waiting for the buffers of the shared ring that connections
    /// their handler let go still hold. With a ring per connection only those parked are looked at, as
    /// no other connection's buffers can serve them. For the first two it reads a list of when each
    /// connection next needs a check, and touches only those that are due.
    /// A write shutdown deferred behind a flush is not a reason either: those are in a queue of their
    /// own, looked at on every tick.
    /// </remarks>
    private void TcpSweep()
    {
        foreach (int listenFd in _acceptPaused)
        {
            SubmitAcceptMultishot(listenFd);
        }
        _acceptPaused.Clear();

        RunDeferredWriteShutdowns();

        // Before the rescue: before 6.8 it takes the oldest waiter out of the line to restart it alone, and with one waiter
        // the walk would then see none and leave the buffers a let-go connection holds where they are.
        bool starved = _recvStarved.Count > 0;
        if (starved && !_starvedRestarted && !CqOverflowed)   // as a pass: none armed while the overflow list holds any
        {
            RescueStarvedRecvs();
        }
        _starvedRestarted = false;

        if (starved && _incremental)
        {
            ReturnStarvedBuffers();
            starved = false;   // nothing another connection holds can serve them
        }

        if (!starved && _readTimeoutMs <= 0 && _sendTimeoutMs <= 0 && _acceptFleet is null)
        {
            CloseCondemnedStarved();
            return;
        }

        CheckConnections(Native.MonotonicMs, starved);
        CloseCondemnedStarved();
    }

    // Those due for a check. All of them while a recv waits for a buffer: any may hold some for nobody.
    private void CheckConnections(long now, bool starved)
    {
        Span<long> nextCheckMs = _nextCheckMs.AsSpan(0, _slotsUsed);
        for (int slot = 0; slot < nextCheckMs.Length; slot++)
        {
            if (now < nextCheckMs[slot] && !starved)
            {
                continue;
            }

            TcpConnection? conn = _slots[slot];
            if (starved && conn is { HandlerReleased: true })
            {
                ReturnReleasedBuffers(conn);
            }
            nextCheckMs[slot] = conn is null || conn.SweepClosed ? long.MaxValue : CheckConnection(conn, now);
        }

        if (_acceptFleet is not null)
        {
            PublishQuiet();
        }
    }

    // Closes the connection if one of its clocks has run out. Returns when it next needs a check: no sooner can one run out,
    // as whatever happens until then restarts them, and one that is not running starts at NowMs at the soonest.
    private long CheckConnection(TcpConnection conn, long now)
    {
        // Sending, so not waiting on the peer: only the send clock applies, and the read clock
        // restarts once the flush is done. A flush call off the reactor can be caught here before it
        // has armed, with the last flush's time still on the clock: it is not judged by that. Nor may
        // it have anything to send, and then the read clock goes on as if it had not been.
        bool sending = conn.FlushOutstanding;
        bool armed = conn.FlushArmed;
        bool waiting = conn.WaitingOnPeer(out long waitingSinceMs);

        long sendEndsMs = EndsMs(armed ? Volatile.Read(ref conn.FlushArmedMs) : NowMs, _sendTimeoutMs);
        long readEndsMs = EndsMs(waiting ? waitingSinceMs : NowMs, _readTimeoutMs);
        if (sending ? armed && now > sendEndsMs : waiting && now > readEndsMs)
        {
            TcpSweepClose(conn);
            return long.MaxValue;
        }

        // A handler can have ended the writing and read on: when it ends, the read clock counts from back then (WaitingOnPeer).
        long nextMs = Math.Min(Math.Min(sendEndsMs, readEndsMs), EndsMs(conn.WriteShutdownMs, _readTimeoutMs));
        return _acceptFleet is null ? nextMs : Math.Min(nextMs, CountQuiet(conn, now));
    }

    // Never, with the timeout off or before the clock has a start (0).
    private static long EndsMs(long fromMs, int timeoutMs) => timeoutMs > 0 && fromMs > 0 ? fromMs + timeoutMs : long.MaxValue;

    // Incremental mode: a recv parked on a ring its handler filled and then let go of, which nobody will empty.
    private void ReturnStarvedBuffers()
    {
        foreach (ulong parked in _recvStarved)
        {
            if (ConnAt((int)(uint)parked, (ushort)(parked >> 32)) is { HandlerReleased: true } conn)
            {
                ReturnReleasedBuffers(conn);
            }
        }
    }

    // A condemned connection whose recv is parked has no completion coming for its shutdown to end.
    private void CloseCondemnedStarved()
    {
        for (int i = _recvStarved.Count - 1; i >= 0; i--)
        {
            ulong parked = _recvStarved[i];
            if (ConnAt((int)(uint)parked, (ushort)(parked >> 32)) is { SweepClosed: true } conn)
            {
                _recvStarved.RemoveAt(i);
                CloseFromRecv(conn);
            }
        }
    }

    /// <summary>
    /// End one connection the sweep has condemned - and nothing more than that.
    /// </summary>
    /// <remarks>
    /// shutdown() is what the PEER sees, and it is also what releases the connection: a
    /// TcpConnection is held by two refs, the handler's and the reactor's, and the reactor's is
    /// given up only when its outstanding operation completes. For an idle connection that is a
    /// multishot recv against a peer saying nothing, which otherwise never completes; for a stalled
    /// one it is a SEND the peer's closed window is holding, which otherwise never completes
    /// either. Shutting the socket down ends both.
    ///
    /// MarkClosed is what wakes a handler parked on a read or a flush NOW, with the closed state its
    /// loop already knows how to handle, rather than one io_uring round trip later. The send being
    /// timed out ends when shutdown() fails it: the slab is the kernel's until then.
    ///
    /// It also cancels the connection's recv, because the shutdown alone doesn't always end it. A peer still
    /// sending when the shutdown lands gets a reset, and the kernel can then leave a multishot recv that was
    /// busy at that moment uncompleted for good (seen on 6.14, under a flood). That holds the connection, its
    /// descriptor and its slot until the reactor stops. The cancel's -ECANCELED runs CloseFromRecv, the same
    /// teardown the recv's own end runs. A recv that ended first leaves the cancel nothing to find, and a recv
    /// that ends on its own afterwards is torn down instead of armed again (OnRecvEnded).
    ///
    /// What this deliberately does NOT do is clear the table slot or release a ref. The teardown
    /// those completions already run (CloseFromRecv, and the send path's res &lt;= 0 branch) is the
    /// one that gets the refcount right, and it only runs once the kernel has finished with the
    /// connection's slab. Releasing the reactor's ref here instead would let the connection reach
    /// zero - and be recycled, with its slab freed or resized - while a SEND the kernel has not
    /// given back still points into it.
    ///
    /// A parked recv (RearmStarvedRecvs) has no completion to wait for, and nothing to cancel, so
    /// <see cref="TcpSweep"/> runs that teardown itself.
    /// </remarks>
    private void TcpSweepClose(TcpConnection conn)
    {
        conn.SweepClosed = true;   // one shutdown per connection, not one per tick until it lands

        conn.SuppressWriteShutdown();   // this shutdown ends both sides
        shutdown(conn.ClientFd, SHUT_RDWR);
        conn.MarkClosed();

        // A reactor without a ring, one the kernel refused or that never ran, has armed no recv to cancel. Nor is there one
        // to cancel past the loop: the teardown's walk comes before the ring's dispose, which ends every recv, and a loop
        // that faulted on a full ring would have the cancel's SQE throw there, and skip the rest of the teardown.
        if (_ring is not null && !_loopOver)
        {
            SubmitCancel(Tag(KindTcpRecv, (ushort)conn.Generation, conn.Slot));
        }
    }

    /// <summary>
    /// <see cref="TcpConnection.Abort()"/> on the reactor serving the connection: the FIN after the sends still out, as for
    /// a let-go connection, then the end for its handler. A TLS pipe's cancel passes its session, whose close_notify goes
    /// ahead of the FIN; TCP's own drops one still queued. A connection whose end is decided already, in another life, or
    /// out of the table, is left alone.
    /// </summary>
    internal void TcpAbort(TcpConnection conn, int generation, ioxide.tls.TlsSession? tls = null)
    {
        int slot = conn.Slot;
        if (conn.Generation != generation || (uint)slot >= (uint)_slots.Length || _slots[slot] != conn
            || (conn.IsClosed && conn.WriteSideEnded))   // a sweep's close included
        {
            return;
        }

        // What was flushed before the abort goes out ahead of its FIN: a flush asked for from another thread can still be
        // in the flush queue. Its send then waits in the ring for the pass to submit it, and the FIN below waits for it
        // (FlushOutstanding), so nothing has to be submitted here.
        DrainFlushQ();

        // The FIN first: MarkClosed wakes the handler inline, and a TLS pipe it disposes must find the end decided.
        if (tls is not null)
        {
            tls.EndWrites(default, closeNotify: true);
        }
        else
        {
            conn.DropCloseNotify();
            conn.ShutdownWrite();   // the FIN, behind the sends still out, zero-copy ones included
        }
        conn.MarkClosed();
    }
}
