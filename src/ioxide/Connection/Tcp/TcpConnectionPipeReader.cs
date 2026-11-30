using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;
using ioxide.utils;

namespace ioxide;

/// <summary>
/// Adapts the raw <see cref="TcpConnection"/> read API to a <see cref="PipeReader"/>, allocation-free
/// at steady state: a parked read is the connection's own read listener (no async state machine, and
/// no second value-task source in between - see <see cref="IRecvListener"/>), recv slices live in
/// pooled segments on a persistent chain, and consumption trims the chain's front. Honors
/// <c>examined</c>: when everything held has been examined, ReadAsync waits for new bytes instead of
/// returning the same data again. A wait ends as a Pipe's does, on <see cref="CancelPendingRead"/> or the read's
/// token, from any thread: the read is woken where reads complete, on the connection's reactor.
/// </summary>
public sealed unsafe class TcpConnectionPipeReader : PipeReader, IValueTaskSource<ReadResult>, IRecvBufferHolder, IRecvListener
{
    // One pooled object per held recv slice: sequence segment + reusable memory
    // manager + the original ring item (needed to return the buffer).
    private sealed class Slice : ReadOnlySequenceSegment<byte>
    {
        public readonly UnmanagedMemoryManager Manager = new(null, 0);
        public SpscRecvRing.Item Item;
        public Slice? NextSlice;

        public void Set(in SpscRecvRing.Item item)
        {
            Item = item;
            Manager.Reset(item.Ptr, item.Len, item.Bid, item.Gen);
            Memory = Manager.Memory;
            Next = null;
            NextSlice = null;
            RunningIndex = 0;
        }

        public void Link(Slice next)
        {
            next.RunningIndex = RunningIndex + Memory.Length;
            Next = next;
            NextSlice = next;
        }
    }

    private readonly TcpConnection _conn;
    private readonly int _generation;

    // Held slices, oldest first. _headConsumed is the consumed prefix of the
    // head slice; consumption never mutates segments, it moves the sequence start.
    private Slice? _head;
    private Slice? _tail;
    private int _headConsumed;
    private long _heldBytes;    // unconsumed bytes across the chain
    private long _examined;     // of those, how many the caller already examined

    private readonly Stack<Slice> _pool = new();
    private ReadOnlySequence<byte> _lastSequence;

    // Parked-read plumbing: the connection calls OnRecvReady when its read completes, and that
    // completes the one value task the caller awaits - this core's.
    private ManualResetValueTaskSourceCore<ReadResult> _core = new()
    {
        RunContinuationsAsynchronously = false,
    };

    private bool _completed;
    private bool _connectionClosed;

    // CancelPendingRead's, set on any thread and taken once (TakeCancel) by the read it ends: read, then cleared, a cancel
    // landing in between was lost.
    private int _cancelRequested;

    // The token of the read that waits, watched from its park (OnParking) to its completion.
    private CancellationToken _readToken;
    private CancellationTokenRegistration _readCancellation;
    private bool _readWatched;

    // Closed by a receive-queue overflow, which dropped data: an error, never the clean end a peer's close is.
    private bool LostToOverflow => _connectionClosed && _conn.RecvOverflowed;

    public TcpConnectionPipeReader(TcpConnection connection)
    {
        _conn = connection ?? throw new ArgumentNullException(nameof(connection));
        _generation = connection.Generation;

        // So the reactor can reclaim at recycle what this reader dequeued and never gave back.
        _conn.BufferHolder = this;
    }

    /// <summary>
    /// Whether the connection is still in the life this reader was made for. Connections are pooled: once this is
    /// false, the connection has ended and may already be serving another client.
    /// </summary>
    public bool IsValid() => _conn.Generation == _generation;

    public override ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfCompleted();

        if (TakeCancel())
        {
            return new ValueTask<ReadResult>(BuildResult(isCanceled: true));
        }

        // Unexamined bytes (or a closed connection) complete synchronously.
        if (_heldBytes > _examined || _connectionClosed)
        {
            return LostToOverflow
                ? ValueTask.FromException<ReadResult>(TcpConnection.RecvOverflowError())
                : new ValueTask<ReadResult>(BuildResult(isCanceled: false));
        }

        // Everything held was examined - wait for new bytes. A park resets the core first (OnParking),
        // so the version is read after it; it watches the token too.
        _readToken = cancellationToken;
        while (true)
        {
            // Unless the token is canceled: before the call, or since - its wake found the read on its way to the park
            // and had it served instead, with nothing new.
            if (cancellationToken.IsCancellationRequested)
            {
                EndWatch();
                return ValueTask.FromCanceled<ReadResult>(cancellationToken);
            }

            if (!_conn.TryReadOrPark(this, out RecvSnapshot snapshot))
            {
                return new ValueTask<ReadResult>(this, _core.Version);
            }

            if (Ingest(snapshot) || _connectionClosed || CancelAsked)
            {
                EndWatch();   // a park served at once, by a completion that came while it was readied
                if (LostToOverflow)
                {
                    return ValueTask.FromException<ReadResult>(TcpConnection.RecvOverflowError());
                }
                return new ValueTask<ReadResult>(BuildResult(TakeCancel()));
            }
            // Spurious wake with nothing new: arm again.
        }
    }

    // The connection is parking this reader, past its guards: the caller's value task, ready before
    // the arm. Not for a re-park from inside OnRecvReady, whose caller is still waiting on the one it has.
    void IRecvListener.OnParking()
    {
        if (!_reparking)
        {
            _core.Reset();

            // Watched from here, where the slot is claimed and nothing delivers before the park is published: whatever
            // completes the read finds the registration to undo.
            if (_readToken.CanBeCanceled && !_readWatched)
            {
                Watch();
            }
        }
    }

    // OnRecvReady's re-park for the same caller, on the delivering thread.
    private bool _reparking;

    // The connection's read completed while this reader was parked on it - inline on the reactor for
    // a recv, a close made there or a wake (CancelPendingRead, the token), on the closing thread for a close made elsewhere.
    void IRecvListener.OnRecvReady(RecvSnapshot snapshot)
    {
        bool news = Ingest(snapshot) || _connectionClosed || CancelAsked;
        if (!news && !_readToken.IsCancellationRequested)
        {
            // Nothing new: re-arm without completing the caller.
            _reparking = true;
            try
            {
                while (true)
                {
                    if (!_conn.TryReadOrPark(this, out snapshot))
                    {
                        return;
                    }

                    if (Ingest(snapshot) || _connectionClosed || CancelAsked)
                    {
                        news = true;
                        break;
                    }

                    if (_readToken.IsCancellationRequested)
                    {
                        break;
                    }
                }
            }
            finally
            {
                _reparking = false;   // before the caller resumes: its next read is a new one
            }
        }

        EndWatch();

        if (LostToOverflow)
        {
            _core.SetException(TcpConnection.RecvOverflowError());
            return;
        }

        if (!news)
        {
            // Woken by its token, with nothing to hand over: what comes later waits for the next read.
            _core.SetException(new OperationCanceledException(_readToken));
            return;
        }

        _core.SetResult(BuildResult(TakeCancel()));
    }

    private bool CancelAsked => Volatile.Read(ref _cancelRequested) != 0;

    // Read first: the exchange only when there is a cancel to take, so a read that ends without one costs a load.
    private bool TakeCancel() => CancelAsked && Interlocked.Exchange(ref _cancelRequested, 0) != 0;

    private static readonly Action<object?> s_wake = static reader => ((TcpConnectionPipeReader)reader!).Wake();

    // Any thread: a cancel goes where the read it ends is woken - the reactor serving the connection, followed through
    // the connection's host wherever it moves to (TcpConnection.RingHost).
    private void PostWake() => _conn.RingHost.ScheduleOnReactor(s_wake, this);

    // On that reactor, where reads are delivered. Never a later life's read.
    private void Wake()
    {
        if (IsValid())
        {
            _conn.WakeParkedRead();
        }
    }

    private static readonly Action<object?> s_tokenCanceled = static reader => ((TcpConnectionPipeReader)reader!).PostWake();

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Watch()
    {
        _readWatched = true;
        _readCancellation = _readToken.UnsafeRegister(s_tokenCanceled, this);   // one canceled already calls back now: it only posts
    }

    private void EndWatch()
    {
        if (_readWatched)
        {
            _readWatched = false;
            _readCancellation.Unregister();   // never waits: a callback already running only posts the wake
            _readCancellation = default;
        }
    }

    // Drain a snapshot into the chain. Returns true if any bytes were added.
    private bool Ingest(in RecvSnapshot snapshot)
    {
        bool any = false;

        while (_conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
        {
            if (!item.HasBuffer)
            {
                continue;
            }

            Slice slice = _pool.TryPop(out Slice? pooled) ? pooled : new Slice();
            slice.Set(in item);

            if (_tail == null)
            {
                _head = _tail = slice;
                _headConsumed = 0;
            }
            else
            {
                _tail.Link(slice);
                _tail = slice;
            }

            _heldBytes += item.Len;
            any = true;
        }

        if (snapshot.IsClosed)
        {
            _connectionClosed = true;
        }

        return any;
    }

    private ReadResult BuildResult(bool isCanceled)
    {
        _lastSequence = _head == null
            ? default
            : new ReadOnlySequence<byte>(_head, _headConsumed, _tail!, _tail!.Memory.Length);

        return new ReadResult(_lastSequence, isCanceled, _connectionClosed);
    }

    public override bool TryRead(out ReadResult result)
    {
        ThrowIfCompleted();

        if (TakeCancel())
        {
            result = BuildResult(isCanceled: true);
            return true;
        }

        if (_heldBytes > _examined || _connectionClosed)
        {
            if (LostToOverflow)
            {
                throw TcpConnection.RecvOverflowError();
            }
            result = BuildResult(isCanceled: false);
            return true;
        }

        result = default;
        return false;
    }

    public override void AdvanceTo(SequencePosition consumed) => AdvanceTo(consumed, consumed);

    public override void AdvanceTo(SequencePosition consumed, SequencePosition examined)
    {
        if (_head == null)
        {
            return;
        }

        long consumedBytes;
        long examinedBytes;

        // One slice held - a request that arrived in one recv, the common case - and both positions on
        // it, from the result whose sequence starts there. A position into the slice is the slice and an
        // index into its memory, so each offset is the index less what was already consumed: what the
        // GetOffset calls below compute, without them. The bound is the slice's own unconsumed length,
        // as GetOffset's bounds check is, so it holds whatever the byte counters say; the casts wrap a
        // negative offset into one past it. Anything else - more than one slice, a position on another
        // segment, an index out of range, a sequence that is not the last result's - takes those calls,
        // which refuse an index the sequence does not hold.
        Slice head = _head;
        uint unconsumed = unchecked((uint)(head.Memory.Length - _headConsumed));
        uint consumedIndex = unchecked((uint)(consumed.GetInteger() - _headConsumed));
        uint examinedIndex = unchecked((uint)(examined.GetInteger() - _headConsumed));
        if (head == _tail
            && ReferenceEquals(consumed.GetObject(), head)
            && ReferenceEquals(examined.GetObject(), head)
            && ReferenceEquals(_lastSequence.Start.GetObject(), head)
            && consumedIndex <= unconsumed
            && examinedIndex <= unconsumed)
        {
            consumedBytes = consumedIndex;
            examinedBytes = examinedIndex;
        }
        else
        {
            // GetOffset measures from the start *segment*, not the sequence's logical start. When the
            // held sequence begins mid-segment (the head recv slice is partially consumed - a request
            // whose header and body arrive in one recv), GetOffset over-counts by _headConsumed. Rebase
            // by the sequence start so consumed/examined stay consistent with the relative
            // _heldBytes/_examined counters below. Without this, _heldBytes underflows negative and the
            // next ReadAsync parks forever waiting for bytes that already arrived (the hang seen on
            // chunked request bodies, which read again for the terminating chunk).
            long startOffset = _lastSequence.GetOffset(_lastSequence.Start);
            consumedBytes = _lastSequence.GetOffset(consumed) - startOffset;
            examinedBytes = _lastSequence.GetOffset(examined) - startOffset;
        }

        if (examinedBytes < consumedBytes)
        {
            examinedBytes = consumedBytes;
        }

        // Trim fully-consumed slices off the front; their buffers go back to the ring.
        long remaining = consumedBytes;
        while (remaining > 0 && _head != null)
        {
            int available = _head.Memory.Length - _headConsumed;

            if (remaining >= available)
            {
                _conn.ReturnBuffer(in _head.Item);

                Slice released = _head;
                _head = released.NextSlice;
                if (_head == null)
                {
                    _tail = null;
                }
                _headConsumed = 0;
                _pool.Push(released);

                remaining -= available;
            }
            else
            {
                _headConsumed += (int)remaining;
                remaining = 0;
            }
        }

        _heldBytes -= consumedBytes;
        _examined = Math.Min(examinedBytes - consumedBytes, _heldBytes);
    }

    /// <summary>
    /// Ends the read that waits, or else the next one, with a result marked canceled, from any thread. The read is woken
    /// on the connection's reactor, where reads complete, wherever the connection is by then.
    /// </summary>
    public override void CancelPendingRead()
    {
        Volatile.Write(ref _cancelRequested, 1);   // before the wake, which the read it ends answers by looking for it
        PostWake();
    }

    public override void Complete(Exception? exception = null)
    {
        if (_completed)
        {
            return;
        }

        _completed = true;

        ReleaseHeld();
    }

    void IRecvBufferHolder.ReleaseHeldBuffers() => ReleaseHeld();

    /// <summary>
    /// Hand every held slice's buffer back to the ring and forget the chain.
    /// </summary>
    /// <remarks>
    /// Called by <see cref="Complete"/>, and by the reactor for a reader whose caller never completed
    /// it: at recycle (<see cref="TcpConnection.ReleaseHeldRecvBuffers"/>), or sooner once its handler
    /// has let go and a recv needs the buffers. Idempotent: once the
    /// chain is empty it does nothing, so the ordinary path of Complete-then-recycle returns each
    /// buffer exactly once.
    /// </remarks>
    private void ReleaseHeld()
    {
        // Does NOT de-register: completing leaves a parked read armed, so items can still be
        // ingested after this runs and the holder has to stay reachable. Clear() drops the slot.
        //
        // Terminal, so a reader kept past its handler fails instead of arming against the recycled
        // connection's NEXT tenant and handing out another peer's bytes.
        _completed = true;
        _connectionClosed = true;
        _lastSequence = default;

        while (_head != null)
        {
            _conn.ReturnBuffer(in _head.Item);
            Slice released = _head;
            _head = released.NextSlice;
            _pool.Push(released);
        }

        _tail = null;
        _headConsumed = 0;
        _heldBytes = 0;
        _examined = 0;
    }

    private void ThrowIfCompleted()
    {
        if (_completed)
        {
            throw new InvalidOperationException("Reading is not allowed after the reader was completed.");
        }
    }

    // IValueTaskSource<ReadResult> - forwards to the core armed in ReadAsync.
    ReadResult IValueTaskSource<ReadResult>.GetResult(short token) => _core.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource<ReadResult>.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource<ReadResult>.OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags)
    {
        // Completes on the reactor thread only - strip the context-post so resumes stay inline.
        _core.OnCompleted(continuation, state, token,
            flags & ~ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
    }
}
