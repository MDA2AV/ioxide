using System.Runtime.CompilerServices;
using ioxide.utils;
using static ioxide.Native;

namespace ioxide;

public sealed unsafe partial class Reactor
{
    private readonly Mpsc<ushort> _returnQ = new(1 << 14);
    private readonly Mpsc<ulong>  _flushQ  = new(1 << 12);   // (gen << 32) | slot

#region Wake

    // 1 from a handoff's eventfd write until the loop's next pass, which clears it before draining:
    // the handoffs in between share that one write instead of making their own.
    private int _wakePending;

    // Every handoff from another thread ends here, after its enqueue.
    private void Wake()
    {
        if (Interlocked.Exchange(ref _wakePending, 1) == 0)
        {
            WakeFdWrite();
        }
    }

    // First in each loop pass, so a handoff landing during the drains still wakes the next one.
    // An exchange, not a store: otherwise a queue can read empty before the clear is visible.
    private void ClearWakePending() => Interlocked.Exchange(ref _wakePending, 0);

    // Writers currently holding the eventfd's number, so Teardown can wait them out before it
    // closes. Without the gate a writer that read the old number puts 8 bytes into whatever socket
    // took it next. Off-reactor callers only, next to a syscall, so the two interlocks are free.
    // Reading 0 means the reactor is gone and there is nothing to wake.
    private int _wakeUsers;

    private void WakeFdWrite()
    {
        Interlocked.Increment(ref _wakeUsers);
        try
        {
            int fd = Volatile.Read(ref _wakeFd);
            if (fd > 0)
            {
                ulong v = 1;
                write(fd, &v, 8);   // eventfd becomes readable → multishot poll CQE wakes the loop
            }
        }
        finally
        {
            Interlocked.Decrement(ref _wakeUsers);
        }
    }

    private void ArmWakePoll()
    {
        IoUringSqe* sqe = GetSqeOrFlush();
        Unsafe.InitBlockUnaligned(sqe, 0, 64);
        sqe->opcode    = IORING_OP_POLL_ADD;
        sqe->fd        = _wakeFd;
        sqe->op_flags  = POLLIN;                  // poll32_events
        sqe->len       = IORING_POLL_ADD_MULTI;
        sqe->user_data = Tag(KindWake, 0, _wakeFd);
    }

#endregion

#region Return

    public void EnqueueReturnQ(ushort bid)
    {
        if (Environment.CurrentManagedThreadId == _reactorThreadId)
        {
            ReturnBufferDirect(bid);
            return;
        }
        SpinWait sw = default;
        while (!_returnQ.TryEnqueue(bid))
        {
            // Nothing drains the queue past the stop.
            if (_postsClosed)
            {
                return;
            }
            sw.SpinOnce();
        }
        // Without the wake, a queued return waits for an unrelated CQE; if the ring
        // drains meanwhile, recvs fail with ENOBUFS.
        Wake();
    }

    // Handed back after its connection's life, whose next one can be on another reactor (TcpOptions.Rebalance): a buffer
    // is the one's whose memory it is. Nobody's, once that one has ended.
    internal void ReturnLate(byte* buffer, ushort bid)
    {
        if (OwnsBuffer(buffer))
        {
            EnqueueReturnQ(bid);
            return;
        }
        foreach (Reactor? reactor in _fleet)
        {
            if (reactor is not null && reactor.OwnsBuffer(buffer))
            {
                reactor.EnqueueReturnQ(bid);
                return;
            }
        }
    }

    private bool OwnsBuffer(byte* buffer)
        => buffer >= _bufSlab && buffer < _bufSlab + (_bufferRingEntries * (nuint)_recvBufferSize);

    private void DrainReturnQ()
    {
        bool any = false;
        while (_returnQ.TryDequeue(out ushort bid))
        {
            ReturnBufferLocal(bid);
            any = true;
        }
        if (any)
        {
            PublishBufRingTail();
        }
    }

#endregion

#region Recycle

    // Called by TcpConnection.ReleaseRef at refcount 0. Recycle must run on the reactor (buf_ring + pool are
    // reactor-owned), and both releases are made there: the reactor's by its completions, the sweep and the
    // moves, the handler's by the handler's runner. One made on another thread anyway is posted.
    internal void EnqueueRecycle(TcpConnection conn)
    {
        if (Environment.CurrentManagedThreadId == _reactorThreadId)
        {
            Recycle(conn);
            return;
        }
        ScheduleOnReactor(c => Recycle((TcpConnection)c!), conn);
    }

    private void Recycle(TcpConnection conn)
    {
        conn.MarkClosed();
        SubmitCancel(Tag(KindTcpRecv, (ushort)conn.TagGen, conn.Slot));   // before its slot goes to another
        EndMove(conn);   // closed on its way out: what it had reserved goes back

        // Before DrainRecv, which only sees what is still QUEUED: a reader or stream that pulled
        // buffers out holds the only record of them, and nothing obliges a handler to give them
        // back. A holder can still be GROWING when it gets here: MarkClosed completes a parked read
        // inline, which runs the reader's ingest and dequeues more items - that happens on whichever
        // path marked the connection closed first, so by now the chain holds everything it ever will.
        //
        // Shared mode is where this matters: a stranded id is gone from the one group the reactor
        // draws from. Incremental mode frees the per-connection ring wholesale just below.
        conn.ReleaseHeldRecvBuffers();

        if (_incremental)
        {
            TeardownConnectionBufRing(conn);   // per-conn ring freed wholesale
        }
        else
        {
            conn.DrainRecv();   // return leftover buffers to the shared ring
        }
        close(conn.ClientFd);
        _freeSlots.Push(conn.Slot);   // past the cancel that names it: the next accept takes it
        conn.Clear();

        // Kept for the next accept, or its memory freed right here once the pool is full.
        if (_pool.Count < _poolMax)
        {
            _pool.Push(conn);
        }
        else
        {
            conn.Dispose();
        }
    }

#endregion

#region Flush

    internal void EnqueueFlush(int slot, int gen)
    {
        if (Environment.CurrentManagedThreadId == _reactorThreadId)
        {
            TcpConnection? conn = ConnAt(slot, (ushort)gen);
            if (conn != null)
            {
                SubmitFlush(conn, (ushort)gen);
            }
            return;
        }
        ulong packed = ((ulong)(ushort)gen << 32) | (uint)slot;
        SpinWait sw = default;
        while (!_flushQ.TryEnqueue(packed))
        {
            // Nothing drains the queue past the stop: a connection still on its way from here is sent its flush by the
            // reactor it comes to (Adopt), and a closed one's is released by MarkClosed or ArmFlush's own closed check.
            if (_postsClosed)
            {
                return;
            }
            sw.SpinOnce();
        }
        Wake();

    }
    private void DrainFlushQ()
    {
        while (_flushQ.TryDequeue(out ulong packed))
        {
            int    slot = (int)(uint)packed;
            ushort gen  = (ushort)(packed >> 32);
            // Gen check drops flushes for connections that closed (or whose slot was reused)
            // after queuing.
            TcpConnection? conn = ConnAt(slot, gen);
            if (conn == null)
            {
                continue;
            }

            // A flush from another thread that raced the abort: asked for before it, armed after its MarkClosed, which
            // found nothing armed to let go. Not sent: its caller is let go as closed, and its bytes dropped. TcpAbort
            // drains this queue before it sets Aborted, so what was queued before the abort still goes out. (A flush on the
            // reactor thread can't race it: before TcpAbort it's before the cut, and after it FlushAsync finds it closed.)
            if (conn.Aborted)
            {
                conn.DropFlushAfterAbort();
                continue;
            }
            SubmitFlush(conn, gen);
        }
    }

    // Submits the right send for a pending flush: a vectored SENDMSG for a segmented (multi-segment)
    // response, or the plain contiguous SEND for everything else (incl. the fast path and Grow mode).
    private void SubmitFlush(TcpConnection conn, ushort gen)
    {
        if (!conn.TryClaimFlush())
        {
            return;   // released before it reached the kernel
        }

        if (conn.FlushVectored)
        {
            SubmitSendMsg(conn, gen);
        }
        else
        {
            SubmitSend(conn, gen, conn.WriteBuffer, (uint)conn.WriteInFlight, conn.SendOpFlags);
        }
    }

#endregion
}
