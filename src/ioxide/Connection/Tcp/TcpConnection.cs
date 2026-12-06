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

    private int _readTimeoutDisabled;
    private long _writeShutdownMs;
    private int _writeShutdown;   // 0, 1 made (or suppressed), 2 deferred behind a flush - the tick makes it

    // Under kTLS transmit, a close_notify goes out ahead of the FIN (EndWrites): pending until the flush is idle, then in
    // flight on the ring until its completion makes the write shutdown.
    private int _closeNotifyPending;
    private int _closeNotifyInFlight;

    // This life's close_notify is settled: on its way, from a TLS writer's Complete; sent, by TlsSession.Dispose; or ruled
    // out, by a faulted Complete under kTLS. Nothing else sends one.
    private int _closeNotifySettled;

    // A TLS pipe's cancel (QueueCloseNotifyForAbort): its close_notify goes out although the abort that follows closes the
    // connection, and over BoringSSL it is this record, sent on the ring as it is.
    private int _closeNotifyThroughAbort;
    private byte[]? _closeNotifyRecord;

    /// <summary>
    /// Set once the sweep has shut this connection down, so the next tick skips it instead of
    /// re-issuing shutdown() every 250 ms until the teardown completions land.
    /// </summary>
    internal bool SweepClosed;

    /// <summary>
    /// <see cref="Abort()"/> took it, on the reactor thread: closed for its handler, finishing as a let-go connection does.
    /// What its peer sends from then on is dropped, and its read clock runs from the FIN.
    /// </summary>
    internal bool Aborted;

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

    public TcpConnection(Reactor reactor, int fd, int writeSlabSize = 1024 * 16, int recvQueueEntries = 64, WriteOverflowStrategy overflow = WriteOverflowStrategy.Grow)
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

    // Wake awaiters with closed=1. Reactor-thread or teardown paths only.
    public void MarkClosed()
    {
        Volatile.Write(ref _closed, 1);

        DeliverRead();   // after the store: the read it wakes, or the next one, sees closed = true
        ReleaseParkedFlush();
    }

    /// <summary>
    /// Ends the connection for its handler, from any thread: a read waiting on it ends with the connection closed, and so
    /// does a flush, the one waiting on a peer that stopped reading included; later reads and flushes end at once, and
    /// what is written from then on is dropped. The reactor serving the connection does it on its next pass, after this
    /// returns.
    /// </summary>
    /// <remarks>
    /// The socket is then finished the way a connection whose handler returned is. What was flushed before the abort goes
    /// out, <see cref="TcpOptions.ZeroCopySend"/> sends included, and then the FIN. What the peer sends from then on is
    /// dropped, and the peer's close ends the connection.
    ///
    /// It is a TCP-level end, which knows nothing of TLS: over TLS, nothing written after the abort is encrypted, and the
    /// connection ends with a bare FIN, no close_notify, under BoringSSL and kTLS alike, so the peer can tell it was cut.
    /// To end a TLS connection with its close_notify, cancel through its TLS pipe.
    ///
    /// The clocks bound that, once their time is up, by shutting the socket both ways and closing it. A peer that sends
    /// after that, or whose last bytes were still unread, is reset, and loses what it hadn't read yet; a silent one sees
    /// the FIN it already had. <see cref="TcpOptions.ReadTimeoutMs"/> runs from the FIN, and the FIN waits for the sends
    /// still out: a peer that stops reading holds the connection until <see cref="TcpOptions.SendTimeoutMs"/> after its
    /// flush was handed over, and with that at 0, whatever ReadTimeoutMs is, until it reads or closes. With ReadTimeoutMs
    /// at 0, a peer that reads it all but never closes holds it. Call it while the handler's task runs: once it has ended,
    /// the pooled object may be serving another client.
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
        // Before the decrement, while our ref keeps this life and its fd from being recycled.
        if (Volatile.Read(ref _refs) == 2)
        {
            ShutdownWrite();
        }

        ReleaseRef();
    }

    internal void ReleaseReactorRef() => ReleaseRef();

    // The reactor tore the connection down, so the handler's release shuts nothing down. Called before
    // MarkClosed: the handler it wakes may end inline and be released there, while the reactor's ref is
    // still held.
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

    /// <summary>
    /// The end of the writing, a pipe writer's Complete: what is staged goes out, or is dropped for a faulted end, and the
    /// FIN follows it, behind any flush still in flight (<see cref="ShutdownWrite"/>). With
    /// <paramref name="kernelCloseNotify"/>, for a connection under kTLS transmit, a close_notify goes ahead of the FIN:
    /// once the flush is idle the alert is sent on the ring, a SENDMSG whose cmsg gives its record type, never blocking
    /// the reactor, and the FIN follows its completion. Reactor thread only.
    /// </summary>
    internal void EndWrites(bool sendStaged, bool kernelCloseNotify)
    {
        if (!FlushOutstanding)
        {
            if (!sendStaged)
            {
                DropStaged();
            }
            else
            {
                try
                {
                    TryFlushOrPark(NoFlushListener.Instance);
                }
                catch (InvalidOperationException)
                {
                    // A flush asked for on another thread got in first: it carries what is staged.
                }
            }
        }

        if (kernelCloseNotify && Interlocked.Exchange(ref _closeNotifySettled, 1) == 0)   // not sent by a dispose that came first
        {
            Volatile.Write(ref _closeNotifyPending, 1);
        }
        ShutdownWrite();
    }

    /// <summary>
    /// This life's close_notify is settled: on its way (the TLS writers' Complete), sent (TlsSession.Dispose), or ruled out
    /// (a faulted Complete under kTLS). TlsSession.Dispose sends none then, nor does a TLS cancel.
    /// </summary>
    internal bool CloseNotifySettled => Volatile.Read(ref _closeNotifySettled) == 1;

    // BoringSSL's close_notify is in the slab, behind the answer (TlsEncryptingPipeWriter.Complete); TlsSession.Dispose sent
    // one; or a faulted Complete under kTLS ruled one out.
    internal void MarkCloseNotifySettled() => Volatile.Write(ref _closeNotifySettled, 1);

    /// <summary>
    /// A TLS pipe's cancel, just before its TCP abort (TlsSession.CancelEnd): the close_notify goes out after what was
    /// flushed, the send the abort lets go on included, although the abort closes the connection, and the FIN follows it.
    /// Under kTLS transmit it is the alert; over BoringSSL, <paramref name="boringSslRecord"/>, pinned, which the session
    /// made. Reactor thread only.
    /// </summary>
    internal void QueueCloseNotifyForAbort(byte[]? boringSslRecord)
    {
        Volatile.Write(ref _closeNotifyThroughAbort, 1);
        if (Interlocked.Exchange(ref _closeNotifySettled, 1) == 1)
        {
            return;   // a completion's is on its way already, and goes out all the same; or one was sent, or ruled out
        }
        _closeNotifyRecord = boringSslRecord;
        Volatile.Write(ref _closeNotifyPending, 1);
    }

    // The write side ends: a close_notify waiting for its turn goes out first, and the FIN follows its completion.
    private void EndWriteSide()
    {
        if (Volatile.Read(ref _closeNotifyInFlight) == 1)
        {
            return;   // its completion makes the shutdown
        }

        // A TCP-level end leaves the TLS layer's out: after TcpConnection.Abort(), only a TLS cancel's close_notify goes. The
        // connection's other ends (the sweep, a recv's end, a stop) suppress the write shutdown, which WriteShutdownDone
        // tells; marked closed otherwise, as by a pipe's dispose that ends a parked read, it still writes.
        if (Interlocked.Exchange(ref _closeNotifyPending, 0) == 1 && !WriteShutdownDone
            && (!Aborted || Volatile.Read(ref _closeNotifyThroughAbort) == 1))
        {
            Volatile.Write(ref _closeNotifyInFlight, 1);
            Volatile.Write(ref _writeShutdownMs, _reactor.NowMs);   // the read clock runs from here: the send can wait for room
            try
            {
                var sent = new CloseNotifySent(this, Generation, _closeNotifyRecord);
                sent.Submit();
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

    // A flush that nobody waits for (EndWrites).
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

    /// <summary>
    /// Take this connection off the read timeout for the rest of its life - for an adapter whose
    /// read stays parked while its server works, to a server that keeps its own clocks (Kestrel).
    /// The bound on a peer that never closes once the handler has let go still applies.
    /// </summary>
    public void DisableReadTimeout() => Volatile.Write(ref _readTimeoutDisabled, 1);

    // The peer owes the next move: a read is parked on a connection still on the read timeout, or
    // the handler let go and the write side is shut down. The server's own sends restart the clock; the
    // sweep skips it during a flush.
    internal bool WaitingOnPeer(out long sinceMs)
    {
        if (HandlerReleased || Aborted)
        {
            sinceMs = Volatile.Read(ref _writeShutdownMs);   // 0 until the end starts: the close_notify's send, or the FIN
            return sinceMs != 0;
        }

        if (Volatile.Read(ref _readWaiter) == null || Volatile.Read(ref _readTimeoutDisabled) != 0)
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
        Volatile.Write(ref _recvOverflowed, 0);
        Volatile.Write(ref _flushArmed, 0);
        Volatile.Write(ref _flushInProgress, 0);
        _flushListener = null;
        Volatile.Write(ref FlushArmedMs, 0);
        Volatile.Write(ref ReadParkedMs, 0);
        FlushSeenMs = 0;
        Volatile.Write(ref _readTimeoutDisabled, 0);
        Volatile.Write(ref _writeShutdownMs, 0);
        Volatile.Write(ref _writeShutdown, 0);
        Volatile.Write(ref _closeNotifyPending, 0);
        Volatile.Write(ref _closeNotifyInFlight, 0);
        Volatile.Write(ref _closeNotifySettled, 0);
        Volatile.Write(ref _closeNotifyThroughAbort, 0);
        _closeNotifyRecord = null;
        SweepClosed = false;
        Aborted = false;
        _discard = null;   // the scratch an aborted send's writes went to: not kept for the next life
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
