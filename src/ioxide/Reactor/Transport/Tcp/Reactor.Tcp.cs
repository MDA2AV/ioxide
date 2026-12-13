using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// TCP transport: SO_REUSEPORT listeners, multishot accept, and the stream-shaped recv/send
/// submits and completions that drive <see cref="TcpConnection"/>. Peer transports: Reactor.Udp.cs /
/// Reactor.Quic.cs.
/// </summary>
public sealed unsafe partial class Reactor
{
    private void SubmitRecvMultishot(TcpConnection conn, ushort gen, ushort bgid)
    {
        IoUringSqe* sqe = GetSqeOrFlush();
        Unsafe.InitBlockUnaligned(sqe, 0, 64);
        sqe->opcode    = IORING_OP_RECV;
        sqe->flags     = IOSQE_BUFFER_SELECT;
        sqe->ioprio    = IORING_RECV_MULTISHOT;
        sqe->fd        = conn.ClientFd;
        sqe->buf_index = bgid;
        sqe->user_data = Tag(KindTcpRecv, gen, conn.Slot);
    }

    private void SubmitSend(TcpConnection conn, ushort gen, byte* buf, uint len, uint opFlags)
    {
        IoUringSqe* sqe = GetSqeOrFlush();
        Unsafe.InitBlockUnaligned(sqe, 0, 64);
        sqe->opcode    = conn.UseZc ? IORING_OP_SEND_ZC : IORING_OP_SEND;
        sqe->fd        = conn.ClientFd;
        sqe->addr      = (ulong)buf;
        sqe->len       = len;
        sqe->op_flags  = opFlags;   // MSG_WAITALL by default; cleared for kTLS
        sqe->user_data = Tag(KindTcpSend, gen, conn.Slot);
    }

    // Vectored send: one SQE gathers the write segments (primary + overflow), UIO_MAXIOV at most, from
    // the iovec the connection prepared in BuildIovec. Plain SENDMSG (no zero-copy) for the segmented path.
    private void SubmitSendMsg(TcpConnection conn, ushort gen)
    {
        IoUringSqe* sqe = GetSqeOrFlush();
        Unsafe.InitBlockUnaligned(sqe, 0, 64);
        sqe->opcode    = IORING_OP_SENDMSG;
        sqe->fd        = conn.ClientFd;
        sqe->addr      = (ulong)conn.MsgHdr;
        sqe->len       = 1;
        sqe->op_flags  = conn.SendOpFlags;   // MSG_WAITALL
        sqe->user_data = Tag(KindTcpSend, gen, conn.Slot);
    }

    private void SubmitAcceptMultishot(int listenFd)
    {
        IoUringSqe* sqe = GetSqeOrFlush();
        Unsafe.InitBlockUnaligned(sqe, 0, 64);
        sqe->opcode    = IORING_OP_ACCEPT;
        sqe->ioprio    = IORING_ACCEPT_MULTISHOT;
        sqe->fd        = listenFd;
        sqe->op_flags  = SOCK_CLOEXEC;   // accept_flags
        sqe->user_data = Tag(KindTcpAccept, 0, listenFd);
    }

    // Accept failures that leave the connection in the backlog, so an accept re-armed at once fails
    // again at once (#222): out of descriptors, the process's or the system's, or out of memory.
    private const int ENFILE = 23, EMFILE = 24;

    // Listeners whose accept stopped on one of those; TcpSweep re-arms them on its next tick.
    private readonly List<int> _acceptPaused = [];
    private bool _acceptPauseReported;

    private void ArmTcpAccepts()
    {
        foreach (int listenFd in _listenFds)
        {
            SubmitAcceptMultishot(listenFd);
        }
    }

    // Recv completions, one method per loop mode - the single operation the two modes genuinely
    // differ on (where buffers come from and who returns them).

    private const int ENOBUFS = 105;
    private const int EIO = 5;
    private const int EBADMSG = 74, EMSGSIZE = 90;

    // Under kTLS receive the kernel stops a recv with EIO at a record that isn't application data, and refuses one it can't
    // take, which is logged: EBADMSG for one that doesn't decrypt, EMSGSIZE or EINVAL for a header no TLS record has. The
    // connection then ends as after the client's FIN. True when it stays.
    private bool KernelRxKeeps(TcpConnection conn, ushort gen, int res)
    {
        if (res is -EBADMSG or -EMSGSIZE or -EINVAL)
        {
            Console.Error.WriteLine($"[r{_id}] IOX-TLS-001 kTLS receive: a client record failed with {Native.Errno(res)}, closing the connection");
        }
        return res == -EIO && ReadControlRecord(conn, gen);
    }

    // Under kTLS receive a recv stops with EIO at a record that isn't application data, which waits at the head of the
    // socket. A close_notify ends the client's input and leaves the connection, as BoringSSL's reader does: its recv is
    // armed again past this batch, as one a full completion queue ended, to see the FIN. Anything else ends the
    // connection, a KeyUpdate included, as the kernel decrypts nothing more until it has the next key. One ended for its
    // handler ends here, unless its own close_notify still waits behind a flush, which the teardown would drop.
    private bool ReadControlRecord(TcpConnection conn, ushort gen)
    {
        // Not one past the close_notify: the client is past its end, and reading each would cost a syscall and a pass.
        if ((conn.IsClosed && !conn.WriteShutdownDeferred) || conn.InputEnded || !ioxide.tls.Ktls.ReadCloseNotify(conn.ClientFd))
        {
            return false;
        }

        EndMove(conn);   // one whose cancel this EIO beat is off: no read waits for it now, and the cancel finds nothing
        conn.EndInput();
        ParkUnlessPaused(conn, gen, ringEmpty: false);   // a pause's too, with nothing more queued
        return true;
    }

    // Connections whose multishot recv died on -ENOBUFS, or that a full completion queue ended (OnRecvEnded), packed
    // (gen << 32 | slot), oldest first, both modes (#93). RearmStarvedRecvs restarts them from the loop as buffers they
    // can use come back. Buffers can come back before a recv's -ENOBUFS is seen - handler continuations run inline in CQE
    // dispatch, and a full completion queue holds the -ENOBUFS back for a later enter - even before the pass that restarts
    // other waiters for them: on the shared ring what they don't use is left over for it, a ring per connection is looked
    // at as it parks, and TcpSweep restarts whoever waited a whole tick with buffers free.
    private readonly List<ulong> _recvStarved = [];

    // Shared ring: the buffers handed back so far, and how many of them waiters have been restarted for or were found
    // taken already. What lies between, at most the ring's size, is how many waiters the next pass restarts.
    private long _returnedBuffers;
    private long _rearmedFor;

    // A ring per connection: one got a buffer back, or a waiter parked with one in its ring, since the pass last looked.
    private bool _starvedRingRefilled;

    // A pass restarted a waiter since the last tick, which then leaves them to the loop.
    private bool _starvedRestarted;

    // Linux 6.8+ tells where the kernel is in a ring (IORING_REGISTER_PBUF_STATUS). Before, a tick restarts the oldest
    // waiter alone, and the rest once it found a buffer (_starvedProbe, as packed above, two passes later).
    private bool _ringHeadReadable = true;
    private const ulong NoProbe = ulong.MaxValue;   // no name: a name's top 16 bits are 0, and 0 is one (slot 0)
    private ulong _starvedProbe = NoProbe;
    private int _starvedProbeAge;

    // Recvs parked on -ENOBUFS so far.
    private long _starvedParks;

    // Shared mode: one reactor-wide provided-buffer ring; every CQE consumes a whole buffer, so
    // the EOF and stale paths must hand it straight back to the shared pool.
    private void OnTcpRecvCompletionShared(int slot, ushort gen, int res, uint flags)
    {
        bool   hasBuf = (flags & IORING_CQE_F_BUFFER) != 0;
        ushort bid    = hasBuf ? (ushort)(flags >> IORING_CQE_BUFFER_SHIFT) : (ushort)0;

        TcpConnection? conn = ConnAt(slot, gen);

        if (res == -ENOBUFS)
        {
            // Transient buffer-group exhaustion, not a peer error (#93): the multishot terminated
            // (F_MORE clear), so park the connection; RearmStarvedRecvs resumes it when buffers
            // return to the group.
            OnStarvedRecv(conn, gen);
            return;
        }

        if (res <= 0)
        {
            // The recv a move cancelled, which is the move's to go on with, unless the sweep closed the connection
            // meanwhile: then it ends here. One ended for its handler goes on with the move, which keeps it where it is.
            if (res == -ECANCELED && conn is { MoveState: TcpConnection.MoveCancelling, SweepClosed: false })
            {
                RecvOver(conn);
                return;
            }

            // So too the recv the pause cancelled, unless a teardown cancelled it as well: the sweep's, an overflow's or a
            // failed send's.
            if (res == -ECANCELED
                && conn is { PauseState: TcpConnection.PauseCancelling, SweepClosed: false, CloseAfterSend: false })
            {
                ParkUnlessPaused(conn, gen, ringEmpty: false);
                return;
            }

            // Peer EOF or recv error - reactor owns teardown.
            if (hasBuf)
            {
                ReturnBufferDirect(bid);
            }
            if (conn != null && !(conn.KernelRx && KernelRxKeeps(conn, gen, res)))
            {
                CloseFromRecv(conn);
            }
            return;
        }

        if (conn == null)
        {
            // Stale CQE from the slot's previous tenant.
            if (hasBuf)
            {
                ReturnBufferDirect(bid);
            }
            return;
        }

        if (conn.IsClosed || conn.InputEnded)
        {
            // Nobody reads a connection that has ended for its handler, or whose peer ended its input: what its peer sends
            // until its FIN goes straight back. Queued, RecvQueueEntries of it would end the connection, and with it what is
            // still being sent.
            if (hasBuf)
            {
                ReturnBufferDirect(bid);
            }
        }
        else
        {
            byte* ptr = hasBuf ? _bufSlab + (nuint)bid * (nuint)_recvBufferSize : null;
            if (!conn.Complete(res, bid, hasBuf, ptr))
            {
                CloseFromRecvOverflow(conn, gen);
                return;
            }
            if (conn.RecvQueued >= _recvQueuePauseAt)
            {
                PauseRecv(conn, gen, armed: (flags & IORING_CQE_F_MORE) != 0);
            }
        }

        if ((flags & IORING_CQE_F_MORE) == 0)
        {
            OnRecvEnded(conn, gen);
        }
    }

    // A multishot recv ended on its own, short of an error, as the kernel ends one on a full completion queue. Unless its
    // connection waits for just that, or is over, it is parked: RearmStarvedRecvs arms it again past this batch, once the
    // overflow is drained. Armed now, it would end again at once, and this batch may still close its descriptor, whose
    // number another socket can take by the next enter. One the sweep closed is torn down: the sweep's cancel found nothing.
    private void OnRecvEnded(TcpConnection conn, ushort gen)
    {
        if (conn.SweepClosed)
        {
            CloseFromRecv(conn);
            return;
        }
        if (conn.MoveState == TcpConnection.MoveCancelling)
        {
            RecvOver(conn);
            return;
        }
        ParkUnlessPaused(conn, gen, ringEmpty: false);
    }

    // A connection the sweep closed parks too: CloseCondemnedStarved ends it there.
    private void OnStarvedRecv(TcpConnection? conn, ushort gen)
    {
        if (conn is { MoveState: TcpConnection.MoveCancelling, SweepClosed: false })
        {
            RecvOver(conn);
        }
        else if (conn != null)
        {
            ParkUnlessPaused(conn, gen, ringEmpty: true);
        }
    }

    // Shared ring: once a completion leaves RecvQueuePauseAt deliveries queued the recv pauses: what the peer sends waits in
    // the kernel, and TCP slows the peer down. One still armed is cancelled, and what it brings until its last completion is
    // queued too, in the entries left past the pause; one that ended with this completion is down already. Not one a move
    // is cancelling, nor one ended for its handler, whose recv reads on to the peer's FIN.
    private void PauseRecv(TcpConnection conn, ushort gen, bool armed)
    {
        if (conn.PauseState != TcpConnection.PauseNone || conn.MoveState != TcpConnection.MoveNone || conn.IsClosed)
        {
            return;
        }

        conn.BeginPause();
        if (armed)
        {
            SubmitCancel(Tag(KindTcpRecv, gen, conn.Slot));
        }
    }

    // A recv that ended short of an error, on a connection that stays, is parked: RearmStarvedRecvs arms it again past this
    // batch. On the shared ring, unless its connection is read and its queue is past RecvQueueResumeAt, whatever ended it:
    // then it stays down for the pause, and the reader resumes it. A recv armed with data waiting can bring 99 completions
    // in its first batch, which the options leave room for at RecvQueueResumeAt (TcpOptions.RecvQueueEntries). One the
    // pause cancelled is resumed here if it needn't stay down. Set down before the queue is read, as a reader takes before
    // it reads the state: one of the two sees the other's. A ring per connection pauses nothing: its queue holds a delivery
    // per buffer at most, and is sized for them.
    private void ParkUnlessPaused(TcpConnection conn, ushort gen, bool ringEmpty)
    {
        bool read = !conn.IsClosed && !conn.InputEnded;
        if (!_incremental && (conn.PauseState == TcpConnection.PauseCancelling || (read && !conn.RecvQueueDrained)))
        {
            conn.PauseDownNow();
            if (!read || conn.RecvQueueDrained)
            {
                conn.PostResume();
            }
            return;
        }
        ParkStarvedRecv(conn, gen, ringEmpty);
    }

    // The posted resume of a recv the pause left down (TcpConnection.PostResume), at the top of a pass: past the batch, where
    // nothing can close its descriptor before the enter. While completions wait in the kernel's overflow list it parks
    // instead, and RearmStarvedRecvs arms it once the list is empty. Not one whose connection has left the table since.
    internal void ResumeRecv(TcpConnection conn)
    {
        ushort gen = (ushort)conn.TagGen;
        if (ConnAt(conn.Slot, gen) != conn)
        {
            return;
        }
        if (CqOverflowed)
        {
            ParkStarvedRecv(conn, gen, ringEmpty: false);
            return;
        }
        conn.ReadParkedMs = NowMs;   // the wait was ours, as for a parked recv
        // Not polled first (IORING_RECVSEND_POLL_FIRST), for all its smaller first batch: on a kernel without the fix for
        // multishot recv's lost hang-up, 6.14 among them, such a recv misses a reset that came behind the data it finds.
        SubmitRecvMultishot(conn, gen, BgId);   // the shared ring's: a ring per connection pauses nothing
    }

    // Incremental mode: per-connection IOU_PBUF_RING_INC ring - the kernel keeps appending into
    // one bid at a running offset, so instead of returning buffers per CQE this tracks
    // offset/refcount/kernel-done per buffer (the ring is freed wholesale in Recycle).
    private void OnTcpRecvCompletionIncremental(int slot, ushort gen, int res, uint flags)
    {
        bool   more    = (flags & IORING_CQE_F_MORE)     != 0;
        bool   hasBuf  = (flags & IORING_CQE_F_BUFFER)   != 0;
        bool   bufMore = (flags & IORING_CQE_F_BUF_MORE) != 0;
        ushort bid     = hasBuf ? (ushort)(flags >> IORING_CQE_BUFFER_SHIFT) : (ushort)0;

        TcpConnection? conn = ConnAt(slot, gen);

        if (res == -ENOBUFS)
        {
            // Per-connection group drained - e.g. a body larger than the ring while the handler
            // still holds buffers (#93). Park; the loop re-arms once a buffer recycles.
            OnStarvedRecv(conn, gen);
            return;
        }

        if (res <= 0)
        {
            // The recv a move cancelled, which is the move's to go on with, unless the sweep closed the connection
            // meanwhile: then it ends here. One ended for its handler goes on with the move, which keeps it where it is.
            if (res == -ECANCELED && conn is { MoveState: TcpConnection.MoveCancelling, SweepClosed: false })
            {
                RecvOver(conn);
                return;
            }

            // Peer EOF / recv error - the per-conn ring is freed in Recycle.
            if (conn != null && !(conn.KernelRx && KernelRxKeeps(conn, gen, res)))
            {
                CloseFromRecv(conn);
            }
            return;
        }

        if (conn == null)
        {
            return;   // stale CQE; its ring is already gone
        }


        // Data lands at the buffer's running offset; the kernel keeps appending
        // to this bid until the buffer is full (F_BUF_MORE clear).
        byte* ptr = conn.BufSlab + (nuint)bid * (nuint)_incRecvBufferSize + (nuint)conn.CumOffset![bid];
        conn.CumOffset[bid] += res;
        // F_BUF_MORE alone decides: a recv ended by a full CQ still has its buffer at the ring head, part filled.
        if (!bufMore)
        {
            conn.KernelDone![bid] = true;
        }

        if (conn.IsClosed || conn.InputEnded)
        {
            // Nobody reads a connection that has ended for its handler, as in shared mode: the slice is not queued, and its
            // buffer goes back once the kernel is done with it, unless something queued before still holds it.
            if (conn.KernelDone![bid] && conn.RefCount![bid] <= 0)
            {
                ReturnConnectionBuffer(conn, bid);
            }
        }
        // Grown into the last item, the slice is handed back with it: the buffer's count stays.
        else if (!conn.TryExtendRecv(res, bid, ptr))
        {
            conn.RefCount![bid]++;
            if (!conn.Complete(res, bid, hasBuffer: true, ptr))
            {
                CloseFromRecvOverflow(conn, gen);
                return;
            }
        }

        if (!more)
        {
            OnRecvEnded(conn, gen);
        }
    }

    // Accept, both modes. A reactor busy enough hands the socket to a less busy one (TcpOptions.BalanceAccepts).
    private void OnTcpAcceptCompletion(int listenFd, int res, bool more)
    {
        // From the stop on nothing is accepted, nor a listener armed again: the stop closed them.
        if (_stopRequested)
        {
            if (res >= 0)
            {
                close(res);
            }
            return;
        }

        if (res >= 0)
        {
            _acceptPauseReported = false;
            ushort port = PortOf(listenFd);
            if (_acceptFleet.Length == 0 || !ForwardAccept(res, port))
            {
                StartConnection(res, port);
            }
        }
        else if (res is -EMFILE or -ENFILE or -ENOBUFS or -ENOMEM)
        {
            // Re-armed now it would fail again at once and spin the reactor; once a tick instead,
            // reported once until an accept succeeds.
            if (!_acceptPauseReported)
            {
                _acceptPauseReported = true;
                Console.Error.WriteLine($"[r{_id}] IOX-TCP-004 accept failed with {Native.Errno(res)}: out of file descriptors or memory, retrying every {TickMs} ms");
            }
            if (!more)
            {
                _acceptPaused.Add(listenFd);
            }
            return;
        }
        else
        {
            Console.Error.WriteLine($"[r{_id}] IOX-TCP-005 accept failed with {Native.Errno(res)}");
        }
        if (!more)
        {
            SubmitAcceptMultishot(listenFd);
        }
    }

    // A socket accepted here, or by a busier reactor that reserved its group id here (reserved), becomes a connection of
    // this reactor's, and its handler starts. The mode branch picks the buffer-ring wiring; _incremental is readonly for
    // the reactor's lifetime, so it predicts perfectly.
    private void StartConnection(int clientFd, ushort port, bool reserved = false)
    {
        // A ring per connection holds a delivery per buffer at most in its queue (TryExtendRecv), sized for them.
        TcpConnection conn = _pool.TryPop(out var pooled)
            ? pooled.SetFd(clientFd)
            : new TcpConnection(this, clientFd, _tcp.WriteSlabSize,
                             _incremental ? _connBufRingEntries : _tcp.RecvQueueEntries,
                             _incremental ? WriteOverflowStrategy.Grow : _tcp.WriteOverflow);

        ushort bgid;
        if (_incremental)
        {
            // No ring at the gid cap or short of locked memory: shed this connection, not the reactor. One handed here has
            // its gid reserved, so only locked memory can have run out, which the setup reports for the others.
            if (!SetupConnectionBufRing(conn, reserved))
            {
                if (reserved)
                {
                    ReportNoLockedMemory();
                }
                _pool.Push(conn);   // never tracked nor handed out
                close(clientFd);
                return;
            }
            bgid = conn.Bgid;
        }
        else
        {
            bgid = BgId;
        }

        conn.UseZc = _zeroCopySend;   // config default; kTLS overrides to plain on handshake
        Track(conn);
        conn.InitRefs();
        conn.ListenerPort = port;
        conn.BindSendOpFlags(_sendOpFlags);   // TcpOptions.SendWaitAll; the kTLS handoff clears it
        SubmitRecvMultishot(conn, (ushort)conn.TagGen, bgid);

        _ = RunHandlerAsync(conn);
    }

    // Recv-side teardown, shared by both modes. With a send in the kernel the reactor keeps its ref
    // and the table slot, so the slab cannot be recycled under it; FinishSend lets go (#221). So too
    // with a close_notify's send on the ring, queued or in flight, so its descriptor stays the
    // connection's until the kernel has it; its completion lets go (CloseNotifyOver).
    private void CloseFromRecv(TcpConnection conn)
    {
        EndMove(conn);
        conn.SuppressWriteShutdown();

        if (conn.FlushSubmitted || conn.CloseNotifyInFlight)
        {
            conn.CloseAfterSend = true;
            conn.MarkClosed();
            return;
        }

        Untrack(conn);
        conn.MarkClosed();
        conn.ReleaseReactorRef();
    }

    // A close_notify's send is over (TcpConnection.CloseNotifySent): a teardown that waited for it lets go, unless a send of
    // the connection's own is still in the kernel, whose FinishSend then does.
    internal void CloseNotifyOver(TcpConnection conn)
    {
        if (conn.CloseAfterSend && !conn.FlushSubmitted)
        {
            LetGoAfterSend(conn);
        }
    }

    // Recv-queue overflow - tear down rather than zombify. The multishot recv is still armed
    // (F_MORE was set), so it is also cancelled by exact user_data.
    private void CloseFromRecvOverflow(TcpConnection conn, ushort gen)
    {
        SubmitCancel(Tag(KindTcpRecv, gen, conn.Slot));
        CloseFromRecv(conn);
    }

    // ringEmpty: its recv met the ring empty (-ENOBUFS). Otherwise a full completion queue ended it, after a buffer it
    // found, which tells nothing of the ring.
    private void ParkStarvedRecv(TcpConnection conn, ushort gen, bool ringEmpty)
    {
        conn.ReadParkedMs = NowMs;   // the peer sent; the wait is ours, so the clock restarts
        if (ringEmpty)
        {
            _starvedParks++;
        }
        if (conn.HandlerReleased)
        {
            ReturnReleasedBuffers(conn);
        }

        if (_incremental)
        {
            // Its own ring may have a buffer for it, back before this -ENOBUFS was seen or never taken: the next pass
            // restarts it.
            _starvedRingRefilled |= HasFreeBuffer(conn);
        }
        else if (ringEmpty)
        {
            // Restarted for the buffers counted up to its mark, it found the ring empty: they had been taken. Never past
            // this reactor's own count, whatever the mark says.
            _rearmedFor = Math.Max(_rearmedFor, Math.Min(conn.StarvedRestartMark, _returnedBuffers));
        }

        ulong parked = ((ulong)gen << 32) | (uint)conn.Slot;
        if (ringEmpty && parked == _starvedProbe)
        {
            _recvStarved.Insert(0, parked);   // the tick's probe found the ring empty: it keeps its place
        }
        else
        {
            _recvStarved.Add(parked);
        }
    }

    // A ring per connection: a buffer in it the kernel can still fill, at its head part filled or behind it untouched.
    private bool HasFreeBuffer(TcpConnection conn)
    {
        bool[]? done = conn.KernelDone;
        for (int bid = 0; done is not null && bid < done.Length; bid++)
        {
            if (!done[bid])
            {
                return true;
            }
        }
        return false;
    }

    // Nobody will read a connection its handler let go, and its recv needs a buffer to reach the peer's close, which
    // is what tears it down. So what it holds goes back.
    private void ReturnReleasedBuffers(TcpConnection conn)
    {
        // Not claimed the way recycle claims it, so recycle asks again. It finds nothing: since the let-go, nothing is
        // delivered, so a read left parked takes nothing more.
        conn.BufferHolder?.ReleaseHeldBuffers();
        conn.DrainRecv();
    }

    // Restarts parked recvs (#93), once a loop pass, as many as have a buffer to use: on the shared ring one for each
    // buffer handed back since, oldest first, with a ring per connection those whose own ring has one. So a parked
    // connection can't spin the loop (no buffer, no restart), nor one buffer restart them all. None while completions
    // wait in the kernel's overflow list: a multishot armed then ends at its first.
    private void RearmStarvedRecvs()
    {
        if (_recvStarved.Count == 0 || CqOverflowed)
        {
            return;
        }

        if (_incremental)
        {
            RearmStarvedOwnRings();
        }
        else
        {
            RearmStarvedShared();
        }
    }

    private void RearmStarvedShared()
    {
        // The waiter a tick restarted alone, two passes on, has had its answer: not back in the line, it found a buffer.
        if (_starvedProbe != NoProbe && ++_starvedProbeAge >= 2)
        {
            if (!_recvStarved.Contains(_starvedProbe))
            {
                _rearmedFor = Math.Min(_rearmedFor, _returnedBuffers - _bufferRingEntries);
            }
            _starvedProbe = NoProbe;
        }

        long free = _returnedBuffers - _rearmedFor;
        if (free <= 0)
        {
            return;
        }
        if (free > _bufferRingEntries)
        {
            free = _bufferRingEntries;   // more than the ring holds were handed back while nobody waited
            _rearmedFor = _returnedBuffers - free;
        }

        int looked = 0, restarted = 0;
        while (looked < _recvStarved.Count && restarted < free)
        {
            ulong  parked = _recvStarved[looked++];
            ushort gen    = (ushort)(parked >> 32);
            if (ConnAt((int)(uint)parked, gen) is { } conn)
            {
                conn.StarvedRestartMark = _returnedBuffers;   // its -ENOBUFS again would show what was counted up to here taken
                SubmitRecvMultishot(conn, gen, BgId);
                restarted++;
            }
            // stale entries (recycled connections) just drop
        }
        _recvStarved.RemoveRange(0, looked);
        _rearmedFor += restarted;
        _starvedRestarted |= restarted > 0;
    }

    private void RearmStarvedOwnRings()
    {
        if (!_starvedRingRefilled)
        {
            return;
        }
        _starvedRingRefilled = false;

        int kept = 0;
        for (int i = 0; i < _recvStarved.Count; i++)
        {
            ulong  parked = _recvStarved[i];
            ushort gen    = (ushort)(parked >> 32);
            if (ConnAt((int)(uint)parked, gen) is not { } conn)
            {
                continue;   // stale entries (recycled connections) just drop
            }

            if (HasFreeBuffer(conn))
            {
                SubmitRecvMultishot(conn, gen, conn.Bgid);
                _starvedRestarted = true;
            }
            else
            {
                _recvStarved[kept++] = parked;
            }
        }
        _recvStarved.RemoveRange(kept, _recvStarved.Count - kept);
    }

    // From the tick, for waiters no pass restarted since the last one: the loop missed a buffer they could use, or the
    // ring is still empty. With a ring per connection each one's own is looked at again. The shared ring's free buffers
    // the kernel tells (6.8+), and are as many restarts; before 6.8 the oldest waiter is restarted alone to find out.
    private void RescueStarvedRecvs()
    {
        if (_incremental)
        {
            _starvedRingRefilled = true;
            RearmStarvedOwnRings();
            return;
        }

        if (_ringHeadReadable && TryReadRingHead(out ushort head))
        {
            long free = (ushort)(_bufRingTail - head);
            if (free > 0)
            {
                _rearmedFor = Math.Min(_rearmedFor, _returnedBuffers - free);
                RearmStarvedShared();
            }
            return;
        }

        if (_starvedProbe != NoProbe)
        {
            return;   // still to hear from the last one
        }
        while (_recvStarved.Count > 0)
        {
            ulong  parked = _recvStarved[0];
            ushort gen    = (ushort)(parked >> 32);
            _recvStarved.RemoveAt(0);
            if (ConnAt((int)(uint)parked, gen) is { } conn)
            {
                // Its recv goes in with the next pass's enter, and its answer is in by the pass after.
                conn.StarvedRestartMark = _returnedBuffers;
                SubmitRecvMultishot(conn, gen, BgId);
                _starvedProbe = parked;
                _starvedProbeAge = 0;
                return;
            }
        }
    }

    // Where the kernel is in the shared ring (Linux 6.8+). A kernel that doesn't know the call is not asked again.
    private bool TryReadRingHead(out ushort head)
    {
        var status = new io_uring_buf_status { buf_group = BgId };
        int ret = io_uring_register(_ring.Fd, IORING_REGISTER_PBUF_STATUS, &status, 1);
        if (ret < 0)
        {
            _ringHeadReadable = ret != -EINVAL;
            head = 0;
            return false;
        }
        head = (ushort)status.head;
        return true;
    }

    // Accept-time only; the listener table is tiny (Port + ExtraPorts).
    private ushort PortOf(int listenFd)
    {
        for (int i = 0; i < _listenFds.Length; i++)
        {
            if (_listenFds[i] == listenFd)
            {
                return _listenPorts[i];
            }
        }
        return _port;
    }

    private int[] _listenFds = [];
    private ushort[] _listenPorts = [];

    // One SO_REUSEPORT listener per port; accepts route by listener fd. ServerConfig.Tcp == null, the
    // default, opens none at all, which leaves _listenFds empty and makes ArmTcpAccepts a no-op - a
    // QUIC-only server binds no TCP port rather than accepting onto an unset TcpHandle (#191).
    private void OpenTcpListeners()
    {
        if (!_tcpEnabled)
        {
            return;
        }

        _listenFds = new int[1 + _tcp.ExtraPorts.Length];

        // -1, not the default 0: the loop below can throw partway and Teardown runs on that path,
        // where an unset slot left at 0 would have it close stdin - handing the number to the next
        // socket opened, for a later teardown to shut.
        Array.Fill(_listenFds, -1);
        _listenPorts = new ushort[_listenFds.Length];
        _listenPorts[0] = _port;
        for (int i = 0; i < _tcp.ExtraPorts.Length; i++)
        {
            _listenPorts[i + 1] = _tcp.ExtraPorts[i];
        }
        for (int i = 0; i < _listenFds.Length; i++)
        {
            _listenFds[i] = OpenReusePortListener(_listenPorts[i], _tcp.ListenBacklog, _tcp.Address, _config.DualStack,
                _sendTimeoutMs);
        }
    }

    private void CloseTcpListeners()
    {
        for (int i = 0; i < _listenFds.Length; i++)
        {
            if (_listenFds[i] >= 0)
            {
                // Shut down first: the armed multishot accept holds the socket until the ring's deferred
                // cancel, about 50 ms after the ring goes, and the port stays bound and accepting until then.
                shutdown(_listenFds[i], SHUT_RDWR);
                close(_listenFds[i]);
                _listenFds[i] = -1;
            }
        }
        _acceptPaused.Clear();   // the sweep would arm them again on numbers the stop closed
    }

    // As the sweep ends one it condemns, then aborted: connect to AF_UNSPEC is tcp_disconnect, which resets the peer and
    // drops the send queue, so every send on it completes now, zero-copy notifications included. A kTLS socket refuses
    // the abort and ends by the shutdown alone, which is enough: it never sends zero-copy.
    private void CloseTcpConnections()
    {
        foreach (TcpConnection? conn in _slots.AsSpan(0, _slotsUsed))
        {
            if (conn is not null)
            {
                AbortConnection(conn);
            }
        }
    }

    private void AbortConnection(TcpConnection conn)
    {
        if (!conn.SweepClosed)
        {
            TcpSweepClose(conn);
        }
        ResetPeer(conn.ClientFd);
    }

    private static void ResetPeer(int fd)
    {
        sockaddr_in unspec = default;
        connect(fd, &unspec, (uint)sizeof(sockaddr_in));
    }

    private static int OpenReusePortListener(ushort port, int backlog, IPAddress? address, bool dualStack, int userTimeoutMs)
    {
        int fd = socket(IsIpv6(address, dualStack) ? AF_INET6 : AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0)
        {
            throw new InvalidOperationException($"socket failed: {fd}");
        }

        int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(int));
        setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(int));
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(int));   // accepted sockets inherit it
        if (userTimeoutMs > 0)
        {
            // Inherited too. The kernel aborts a connection whose peer leaves data unacknowledged, or its
            // window shut, this long: a stream of small flushes never shows that to the flush deadline, and a
            // zero-copy send needs it to get its pages back (#245).
            setsockopt(fd, IPPROTO_TCP, TCP_USER_TIMEOUT, &userTimeoutMs, sizeof(int));
        }

        BindTo(fd, port, address, dualStack, "tcp");

        if (listen(fd, backlog) < 0)
        {
            close(fd);
            throw new InvalidOperationException("listen failed");
        }

        return fd;
    }

    private static bool IsIpv6(IPAddress? address, bool dualStack)
        => address is null ? dualStack : address.AddressFamily == AddressFamily.InterNetworkV6;

    // Closes fd on failure: the caller has not stored it anywhere yet. No address is every interface.
    private static void BindTo(int fd, ushort port, IPAddress? address, bool dualStack, string transport)
    {
        int rc;
        if (IsIpv6(address, dualStack))
        {
            // Under DualStack, :: with IPV6_V6ONLY=0 also takes IPv4-mapped peers, so one socket serves both families. A
            // mapped address carries IPv4 alone, and an IPv6-only socket can't bind one.
            int v6only = dualStack || address is { IsIPv4MappedToIPv6: true } ? 0 : 1;
            setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &v6only, sizeof(int));

            sockaddr_in6 addr6 = default;
            addr6.sin6_family = AF_INET6;
            addr6.sin6_port   = Htons(port);
            if (address is not null)
            {
                address.TryWriteBytes(new Span<byte>(addr6.sin6_addr, 16), out _);
                addr6.sin6_scope_id = (uint)address.ScopeId;
            }
            // Otherwise sin6_addr left zero == in6addr_any (::)

            rc = bind(fd, &addr6, (uint)sizeof(sockaddr_in6));
        }
        else
        {
            sockaddr_in addr = default;
            addr.sin_family = AF_INET;
            addr.sin_port   = Htons(port);
            if (address is not null)
            {
                address.TryWriteBytes(new Span<byte>(&addr.sin_addr, sizeof(uint)), out _);   // already network byte order
            }
            // Otherwise s_addr left zero == 0.0.0.0

            rc = bind(fd, &addr, (uint)sizeof(sockaddr_in));
        }

        if (rc < 0)
        {
            close(fd);
            throw new InvalidOperationException($"{transport} bind failed on port {port}{(address is null ? "" : $" of {address}")}");
        }
    }
}
