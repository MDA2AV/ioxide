using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using ioxide.utils;

namespace ioxide;

public sealed unsafe partial class TcpConnection
{
    public int ClientFd { get; private set; }

    // Where the reactor's table holds this connection, and what the tags of its operations name: taken at
    // accept (Reactor.Track), kept until recycle. Before the first, -1, which finds nothing.
    internal int Slot = -1;

    /// <summary>The listener port this connection was accepted on; set per accept.</summary>
    public ushort ListenerPort { get; internal set; }

    // The reactor's NowMs at accept, and the requests counted since: the connection's keep-alive limit (CountRequest).
    internal long AcceptedMs;
    private int _requests;

    /// <summary>
    /// Counts a request on this connection, and says whether it is to be the last: true once the connection has counted
    /// <see cref="TcpOptions.MaxRequestsPerConnection"/>, this one included, or is
    /// <see cref="TcpOptions.MaxConnectionAgeMs"/> old, and from then on. With neither set, the default, it counts nothing
    /// and is false.
    /// </summary>
    /// <remarks>
    /// The protocol on the connection calls it, and ends the connection gracefully after the last request. An HTTP/1 server
    /// calls it for each request, and answers one that is the last with <c>Connection: close</c> and ends the connection
    /// after that answer, as it does for a client's <c>Connection: close</c>: its handler returns, and the FIN follows what
    /// it flushed. <c>ioxide.http2</c> calls it for each stream, with a limit set, and sends GOAWAY at the last. ioxide
    /// itself never ends a connection for it. From the connection's handler, one request at a time.
    /// </remarks>
    public bool CountRequest()
    {
        TcpOptions tcp = _reactor.Tcp;
        return (tcp.MaxRequestsPerConnection > 0 && ++_requests >= tcp.MaxRequestsPerConnection)
            || (tcp.MaxConnectionAgeMs > 0 && _reactor.NowMs - AcceptedMs >= tcp.MaxConnectionAgeMs);
    }

    /// <summary>
    /// Whether either keep-alive limit is set: without one <see cref="CountRequest"/> is always false, so a protocol that
    /// looks here once, as <c>ioxide.http2</c> does, counts nothing per request.
    /// </summary>
    public bool HasKeepAliveLimit => _reactor.Tcp is { MaxRequestsPerConnection: > 0 } or { MaxConnectionAgeMs: > 0 };

    /// <summary>
    /// The reader currently holding recv buffers taken out of this connection's queue, if any.
    /// </summary>
    /// <remarks>
    /// One reference, assigned once when a holder is constructed. Recycle asks it back through
    /// <see cref="ReleaseHeldRecvBuffers"/>, so a buffer a handler stranded by returning early does
    /// not depend on the caller remembering. See <see cref="IRecvBufferHolder"/> for why
    /// <see cref="DrainRecv"/> cannot find those buffers itself.
    /// </remarks>
    internal IRecvBufferHolder? BufferHolder;

    /// <summary>
    /// Hand back whatever a holder is still holding, before the buffers stop being reachable.
    /// Called from the reactor's recycle; a no-op when the holder completed normally, which is the
    /// common path.
    /// </summary>
    /// <remarks>
    /// The slot is claimed rather than read so the reclaim runs at most once. That alone does not
    /// make a double return impossible - the holder still walks its own chain on <c>Complete</c> -
    /// what rules it out is the refcount protocol: recycle runs at refcount zero, which is only once
    /// the handler's task has ended, so a conforming handler has finished with the connection.
    /// </remarks>
    internal void ReleaseHeldRecvBuffers()
        => Interlocked.Exchange(ref BufferHolder, null)?.ReleaseHeldBuffers();

    // The TLS session made for this life until it is disposed: recycle disposes one its application never did.
    internal ioxide.tls.TlsSession? Tls;

    // When the parked read started waiting (TcpOptions.ReadTimeoutMs). Stale once it completes,
    // like FlushArmedMs - clearing it would cost the recv path a store.
    internal long ReadParkedMs;

    // Shared ring: the reactor's count of buffers handed back when it last restarted this connection's recv parked on
    // -ENOBUFS. Left from an earlier life on the same reactor it does no harm: by the time a recv of this life finds the
    // ring empty, every buffer counted up to any earlier count has been published and taken. One that arrives from another
    // reactor starts at 0 (ArriveOn): its mark counted that reactor's buffers.
    internal long StarvedRestartMark;

    // The last sweep that found a flush in flight. Nothing stamps a flush's completion - that is
    // the send path's hottest point - so this is when the server was last seen sending.
    internal long FlushSeenMs;

    private long _writeShutdownMs;
    private int _writeShutdown;   // 0, 1 made (or suppressed), 2 deferred behind a flush - the tick makes it

    // A close_notify the TLS session queued goes out ahead of the FIN: pending until the flush is idle, then in flight on the
    // ring until its completion makes the write shutdown.
    private CloseNotifySent? _closeNotify;
    private int _closeNotifyInFlight;

    /// <summary>
    /// Set once the sweep has shut this connection down, so the next tick skips it instead of
    /// re-issuing shutdown() every 250 ms until the teardown completions land.
    /// </summary>
    internal bool SweepClosed;

    /// <summary>
    /// Whether this connection sends with SEND_ZC (zero-copy). Bound at accept from
    /// <see cref="TcpOptions.ZeroCopySend"/>; kTLS forces it back to plain via the
    /// <see cref="SendOpFlags"/> setter. The reactor branches on this bool per send instead of
    /// dispatching through an indirect function pointer.
    /// </summary>
    internal bool UseZc;

    private uint _sendOpFlags = 0x100;   // MSG_WAITALL

    /// <summary>
    /// op_flags for sends on this connection, bound at accept from <see cref="TcpOptions.SendWaitAll"/>:
    /// MSG_WAITALL by default (the kernel coalesces short sends into one CQE). kTLS rejects
    /// MSG_WAITALL, so <c>ioxide.tls</c> clears this after the handoff; the reactor's partial-send
    /// loop preserves correctness either way. Clearing it through this setter (the kTLS marker) also
    /// pins this connection to plain SEND - SEND_ZC through the TLS ULP gives no benefit and may be
    /// rejected.
    /// </summary>
    public uint SendOpFlags
    {
        get => _sendOpFlags;
        set
        {
            _sendOpFlags = value;
            if (value == 0)
            {
                UseZc = false;
            }
        }
    }

    // The accept-time binding, past the setter: a 0 here is SendWaitAll off, not kTLS, so ZeroCopySend stays.
    internal void BindSendOpFlags(uint opFlags) => _sendOpFlags = opFlags;

    // Which life of this object: the next number on every Clear(), so no two lives share one whichever reactors they
    // were on. The low 16 bits serve as the IVTS token so stale awaiters from a previous pool life are detectable.
    private int _generation = 1;

    // Two owners: the reactor (recv side) and the handler. Init 2 on accept; teardown
    // runs only at 0, so a connection is never recycled under a live handler.
    private int _refs;

    // Reactor thread only: torn down while the kernel had a send; the reactor lets go when it completes.
    internal bool CloseAfterSend;

    public TcpConnection(Reactor reactor, int fd, int writeSlabSize = 1024 * 16, int recvQueueEntries = 128, WriteOverflowStrategy overflow = WriteOverflowStrategy.Grow)
    {
        _reactor = reactor;
        ClientFd = fd;
        _writeSlabSize = writeSlabSize;
        _baseSlabSize = writeSlabSize;
        _overflow = overflow;
        WriteBuffer = (byte*)NativeMemory.AlignedAlloc((nuint)writeSlabSize, 64);
        _recv = new SpscRecvRing(recvQueueEntries);

        _manager = new UnmanagedMemoryManager(WriteBuffer, writeSlabSize);
    }

    /// <summary>
    /// Ends the connection for its handler, the same way for every ending: a read or a flush waiting on it ends at once as
    /// closed, one the kernel is still sending included, and what is written or received from then on is dropped. Reactor
    /// thread only.
    /// </summary>
    internal void MarkClosed()
    {
        if (Volatile.Read(ref _closed) == 1)
        {
            return;   // the end runs once: a call from inside its own wake, or a later one, has nothing to do
        }

        Volatile.Write(ref _closed, 1);

        // Nobody reads the queue now: a recv the pause left down is armed again, to read up to the peer's FIN.
        if (Volatile.Read(ref _recvPause) == PauseDown)
        {
            PostResume();
        }

        DeliverRead();   // after the store: the read it wakes, or the next one, sees closed = true
        ReleaseFlush();
    }

    /// <summary>
    /// Ends the connection from code other than its handler, on another thread or another task on the reactor, while the
    /// handler is parked in a read or a flush: that read or flush ends with the connection closed, later ones end at once,
    /// and what is written from then on is dropped. A handler that can return should just return: that is the normal
    /// ending, and the connection ends the same way. The reactor serving the connection does it on its next pass.
    /// </summary>
    /// <remarks>
    /// The socket is finished as a returned handler's is: what was flushed before goes out,
    /// <see cref="TcpOptions.ZeroCopySend"/> sends included, then the FIN; what the peer sends is dropped, and its close
    /// ends the connection. <see cref="TcpOptions.ReadTimeoutMs"/>, from the FIN, which waits for the sends still out, and
    /// <see cref="TcpOptions.SendTimeoutMs"/>, for a send a peer stopped reading, cut it once their time is up, and a peer
    /// that sends after that is reset. With SendTimeoutMs at 0, a peer that stops reading holds it until it reads or closes.
    ///
    /// Over TLS, Abort() itself sends no close_notify and encrypts nothing more, so the connection ends with a bare FIN and
    /// the peer can tell it was cut. A handler that disposes its TLS pipe before the posted abort runs closes TLS normally
    /// first: close_notify, then the FIN. To end a TLS connection with its close_notify, cancel through its TLS pipe.
    ///
    /// Call it while the handler's task runs: once it has ended, the pooled object may be serving another client.
    /// </remarks>
    public void Abort() => Abort(Generation);

    // Posted to the reactor serving the connection, wherever it has moved, which ends it if it is still in that life.
    // A stopped reactor drops it, unless the connection had gone on to one that hasn't stopped: a stop ends its own.
    internal void Abort(int generation) => RingHost.ScheduleOnReactor(s_abort, (this, generation));

    private static readonly Action<object?> s_abort = static order =>
    {
        (TcpConnection conn, int generation) = ((TcpConnection, int))order!;
        Reactor.Current?.TcpAbort(conn, generation);
    };

    // A life starts here, with two owners: the reactor (released on EOF or error) and the handler (released by
    // the reactor when the handler's task ends, ReleaseHandlerRef).
    internal void InitRefs() => Volatile.Write(ref _refs, 2);

    /// <summary>
    /// Does nothing: the reactor releases the handler's ref itself when the handler's task ends, whether it
    /// returned or threw.
    /// </summary>
    [Obsolete("The reactor releases the connection when the handler's task ends, whether it returned or threw. Remove the call.")]
    public void DecRef()
    {
    }

    /// <summary>
    /// The handler's release, made by the reactor once per connection when the handler's task ends
    /// (<c>RunHandlerAsync</c>), on the connection's reactor thread. A peer still connected gets a FIN; the
    /// read side stays open until it closes, bounded by <see cref="TcpOptions.ReadTimeoutMs"/>, and what it sends
    /// meanwhile is dropped, as nobody is left to read it. The connection can be recycled there and then, and
    /// pooled for the next one accepted.
    /// </summary>
    internal void ReleaseHandlerRef()
    {
        // Before the decrement, while our ref keeps this life and its fd from being recycled; the FIN before what the end wakes.
        if (Volatile.Read(ref _refs) == 2)
        {
            if (FlushOutstanding && !FlushSubmitted)
            {
                _reactor.DrainFlushQ();   // a flush asked for off the reactor and not awaited goes out ahead of the FIN, as for Abort()
            }
            ShutdownWrite();
            MarkClosed();
        }

        ReleaseRef();
    }

    internal void ReleaseReactorRef() => ReleaseRef();

    // The reactor tore the connection down, so the handler's release shuts nothing down, nor is a close_notify sent. Called
    // before MarkClosed: the handler it wakes may end inline and be released there, while the reactor's ref is still held.
    internal void SuppressWriteShutdown() => Volatile.Write(ref _writeShutdown, 1);

    private void ReleaseRef()
    {
        if (Interlocked.Decrement(ref _refs) == 0)
        {
            _reactor.EnqueueRecycle(this);
        }
    }

    // Only meaningful while the connection is in the reactor's table, i.e. the reactor's ref is held.
    internal bool HandlerReleased => Volatile.Read(ref _refs) == 1;

    // shutdown(SHUT_WR), once: tells the kernel this side is done sending. The FIN is the kernel's, behind
    // the bytes it already took; it takes no more, so a flush still in flight would be cut short.
    private void ShutdownWriteNow()
    {
        if (Interlocked.Exchange(ref _writeShutdown, 1) != 1)
        {
            Volatile.Write(ref _writeShutdownMs, _reactor.NowMs);   // the peer's time to close starts now
            Native.shutdown(ClientFd, Native.SHUT_WR);
        }
    }

    internal bool WriteShutdownDone => Volatile.Read(ref _writeShutdown) == 1;   // or suppressed

    // The FIN is made, deferred or suppressed: no close_notify can go ahead of it any more.
    internal bool WriteSideEnded => Volatile.Read(ref _writeShutdown) != 0;

    /// <summary>
    /// Half-close, <c>shutdown(SHUT_WR)</c>: the peer gets a FIN once what has been flushed is out, and
    /// the connection stays - its read side open, its descriptor still released when the handler's task ends.
    /// For a protocol layer that is done sending (HTTP's <c>Connection: close</c>). Nothing may be
    /// written after it. A flush still in flight defers it to the tick after that flush is done; a
    /// connection the reactor already tore down gets none. Reactor thread only (#211).
    /// </summary>
    public void ShutdownWrite()
    {
        if (!FlushOutstanding)
        {
            EndWriteSide();
        }
        else if (Interlocked.CompareExchange(ref _writeShutdown, 2, 0) == 0)   // not over one made, suppressed or already deferred
        {
            _reactor.DeferWriteShutdown(Slot, TagGen);
        }
    }

    /// <summary>
    /// Reactor thread, from the tick: makes the write shutdown deferred behind a flush, once that flush
    /// is over. False while it is still in flight.
    /// </summary>
    internal bool RunDeferredWriteShutdown()
    {
        if (Volatile.Read(ref _writeShutdown) == 2)
        {
            if (FlushOutstanding)
            {
                return false;
            }
            EndWriteSide();
        }

        return true;
    }

    // A pipe writer's Complete: what is staged is sent, or dropped for a faulted end. Any thread: off the reactor its flush
    // is one asked for there.
    internal void SendOrDropStaged(bool send)
    {
        if (FlushOutstanding)
        {
            return;   // nothing can have been staged since that flush armed: writes are refused while it is out
        }

        if (!send)
        {
            DropStaged();
            return;
        }

        try
        {
            TryFlushOrPark(NoFlushListener.Instance);
        }
        catch (InvalidOperationException)
        {
            // A flush asked for on another thread got in first: it carries what is staged.
        }
    }

    // From TlsSession.EndWrites, while the write side is open; a null record is the kTLS alert. Reactor thread only.
    internal void QueueCloseNotify(byte[]? record)
    {
        if (FlushOutstanding && !FlushSubmitted)
        {
            _reactor.DrainFlushQ();   // a flush asked for off the reactor goes first: no end can then let it go unsent ahead of the close_notify
        }
        _closeNotify = new CloseNotifySent(this, Generation, record);
    }

    // Abort() is TCP's end, a bare FIN: a close_notify not yet on the ring stays unsent. Reactor thread only.
    internal void DropCloseNotify() => _closeNotify = null;

    // The write side ends: a close_notify waiting for its turn goes out first, and the FIN follows its completion.
    private void EndWriteSide()
    {
        if (Volatile.Read(ref _closeNotifyInFlight) == 1)
        {
            return;   // its completion makes the shutdown
        }

        if (_closeNotify is { } closeNotify && !WriteShutdownDone)   // a teardown since suppressed both
        {
            _closeNotify = null;
            Volatile.Write(ref _closeNotifyInFlight, 1);
            Volatile.Write(ref _writeShutdownMs, _reactor.NowMs);   // the read clock runs from here: the send can wait for room
            try
            {
                closeNotify.Submit();
                return;
            }
            catch (ObjectDisposedException)
            {
                Volatile.Write(ref _closeNotifyInFlight, 0);   // a stopping reactor submits nothing more: the FIN alone
            }
        }

        ShutdownWriteNow();
    }

    // The close_notify's send: the kTLS alert, a SENDMSG whose cmsg gives its record type, or BoringSSL's record as it is,
    // a SEND resubmitted until it is all out. Once it is done the FIN follows it, in the life it was sent for. A connection
    // recycled meanwhile serves another client, and a reactor that tore it down suppressed its shutdown.
    private sealed unsafe class CloseNotifySent(TcpConnection conn, int generation, byte[]? record) : IRingCompletion
    {
        private int _sent;

        public void Submit()
        {
            if (record is null)
            {
                conn._reactor.SubmitSendMsg(conn.ClientFd, ioxide.tls.Ktls.CloseNotifyMsg, this);
            }
            else
            {
                conn._reactor.SubmitSendNow(conn.ClientFd, (nint)Unsafe.AsPointer(ref record[_sent]), record.Length - _sent, this);
            }
        }

        public void Complete(int result)
        {
            if (conn.Generation != generation)
            {
                return;
            }

            if (record is not null && result > 0 && (_sent += result) < record.Length)
            {
                conn.FlushSeenMs = conn._reactor.NowMs;   // progress restarts the read clock, as a flush's does
                Volatile.Write(ref conn._writeShutdownMs, conn.FlushSeenMs);
                try
                {
                    Submit();   // the rest of the record: a short send
                    return;
                }
                catch (ObjectDisposedException)
                {
                    // the reactor stops: the FIN alone
                }
            }

            Volatile.Write(ref conn._closeNotifyInFlight, 0);
            conn.ShutdownWriteNow();
            conn._reactor.CloseNotifyOver(conn);   // a teardown that waited for it goes on
        }
    }

    /// <summary>
    /// A close_notify's send is on the ring (EndWriteSide), queued or in flight: a teardown keeps the descriptor until it is
    /// over (Reactor.CloseFromRecv), so the number can't be another socket's when the kernel takes it.
    /// </summary>
    internal bool CloseNotifyInFlight => Volatile.Read(ref _closeNotifyInFlight) == 1;

    // A flush that nobody waits for (SendOrDropStaged).
    private sealed class NoFlushListener : IFlushListener
    {
        public static readonly NoFlushListener Instance = new();

        public void OnParking()
        {
        }

        public void OnFlushDone()
        {
        }
    }

    // The peer owes the next move: a read is parked, or the connection has ended for its handler and
    // its write side is ending. The server's own sends restart the clock; the sweep skips it during a flush.
    internal bool WaitingOnPeer(out long sinceMs)
    {
        if (IsClosed)
        {
            sinceMs = Volatile.Read(ref _writeShutdownMs);   // 0 until the end starts: the close_notify's send, or the FIN
            return sinceMs != 0;
        }

        if (Volatile.Read(ref _readWaiter) == null)
        {
            sinceMs = 0;
            return false;
        }

        sinceMs = Math.Max(Volatile.Read(ref ReadParkedMs), Math.Max(Volatile.Read(ref FlushArmedMs), FlushSeenMs));
        return true;
    }

    internal void Clear()
    {
        // Bump generation first so stale IVTS tokens resolve to Closed()/no-op.
        Interlocked.Increment(ref _generation);
        ClearMove();

        // Normally empty already: the teardown's MarkClosed delivered to any read or flush parked here.
        Volatile.Write(ref _readWaiter, null);
        Volatile.Write(ref _pending, 0);
        Volatile.Write(ref _closed, 0);
        Volatile.Write(ref _inputEnded, 0);
        Volatile.Write(ref _recvPause, PauseNone);
        KernelRx = false;
        Volatile.Write(ref _recvOverflowed, 0);
        Volatile.Write(ref _flushArmed, 0);
        Volatile.Write(ref _flushInProgress, 0);
        _flushListener = null;
        Volatile.Write(ref FlushArmedMs, 0);
        Volatile.Write(ref ReadParkedMs, 0);
        FlushSeenMs = 0;
        Volatile.Write(ref _writeShutdownMs, 0);
        Volatile.Write(ref _writeShutdown, 0);
        _closeNotify = null;
        Volatile.Write(ref _closeNotifyInFlight, 0);
        SweepClosed = false;
        _discard = null;   // the scratch the writes after the end went to: not kept for the next life
        CloseAfterSend = false;

        WriteHead = 0;
        WriteTail = 0;
        WriteInFlight = 0;
        ZcNotifPending = 0;

        // Segmented: free the overflow segments, in use (a connection recycled mid-response) or kept, so the
        // pool doesn't retain them either.
        if (_ovCount > 0)
        {
            ReleaseOverflow();
        }
        FreeKeptSegments();

        // Restore an overgrown write slab to its base size so the pool doesn't retain large buffers.
        if (_writeSlabSize != _baseSlabSize)
        {
            NativeMemory.AlignedFree(WriteBuffer);
            WriteBuffer = (byte*)NativeMemory.AlignedAlloc((nuint)_baseSlabSize, 64);
            _writeSlabSize = _baseSlabSize;
            _manager.Reset(WriteBuffer, _baseSlabSize);
        }

        _readSignal.Reset();
        _flushSignal.Reset();

        _recv.Reset();
        BufferHolder = null;
        IncrementalMode = false;
        SendOpFlags = 0x100;   // MSG_WAITALL; a kTLS connection re-sets this per handshake
        ListenerPort = 0;
        _requests = 0;
    }

    public void Dispose()
    {
        if (WriteBuffer != null)
        {
            NativeMemory.AlignedFree(WriteBuffer);
            WriteBuffer = null;
        }
        if (_iov != null)
        {
            NativeMemory.AlignedFree(_iov);
            _iov = null;
        }
        if (_msg != null)
        {
            NativeMemory.AlignedFree(_msg);
            _msg = null;
        }
        DisposeIncremental();
    }
}
