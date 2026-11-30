using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;
// ReSharper disable SuggestVarOrType_BuiltInTypes

namespace ioxide;

/// <summary>
/// Adapts the <see cref="TcpConnection"/> write API to a <see cref="PipeWriter"/>. Writes go straight
/// into the connection's slab; a parked flush is the connection's own flush listener instead of an
/// async state machine or a second value-task source (see <see cref="IFlushListener"/>), so the
/// adapter allocates nothing at steady state. A flush's wait ends on <see cref="CancelPendingFlush"/> or its token,
/// from any thread, while what it sends goes on.
/// </summary>
public sealed class TcpConnectionPipeWriter : PipeWriter, IValueTaskSource<FlushResult>, IFlushListener
{
    private readonly TcpConnection _conn;
    private readonly int _generation;

    private ManualResetValueTaskSourceCore<FlushResult> _core = new()
    {
        RunContinuationsAsynchronously = false,
    };

    private bool _completed;
    private long _unflushed;

    // CancelPendingFlush's, set on any thread and taken once (TakeCancel) by the flush it ends: read, then cleared, a
    // cancel landing in between was lost.
    private int _cancelRequested;

    // The token of the flush that waits, watched from its park (OnParking) to its end.
    private CancellationToken _flushToken;
    private CancellationTokenRegistration _flushCancellation;
    private bool _flushWatched;

    // The reactor's, for Release: the turn it waits out before it lets a caller go, and whether the kernel had the flush
    // in flight when that turn began.
    private TurnEnd? _turnEnd;
    private bool _turnPending;
    private bool _turnSawSend;
    private short _turnVersion;

    public TcpConnectionPipeWriter(TcpConnection connection)
    {
        _conn = connection ?? throw new ArgumentNullException(nameof(connection));
        _generation = connection.Generation;
    }

    /// <summary>
    /// Whether the connection is still in the life this writer was made for. Connections are pooled: once this is
    /// false, the connection has ended and may already be serving another client.
    /// </summary>
    public bool IsValid() => _conn.Generation == _generation;

    public override bool CanGetUnflushedBytes => true;
    public override long UnflushedBytes => _unflushed;

    public override Memory<byte> GetMemory(int sizeHint = 0) => _conn.GetMemory(sizeHint);

    public override Span<byte> GetSpan(int sizeHint = 0) => _conn.GetSpan(sizeHint);

    public override void Advance(int bytes)
    {
        _conn.Advance(bytes);   // first: a count it refuses is not counted
        _unflushed += bytes;
    }

    public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
    {
        if (TakeCancel())
        {
            return new ValueTask<FlushResult>(new FlushResult(isCanceled: true, isCompleted: _completed || _conn.IsClosed));
        }

        _unflushed = 0;
        _flushToken = cancellationToken;   // watched once the flush waits (OnParking)

        if (_conn.TryFlushOrPark(this))
        {
            return new ValueTask<FlushResult>(new FlushResult(isCanceled: false, isCompleted: _completed || _conn.IsClosed));
        }

        // The arm reset the core first (OnParking), so the version is read after it.
        return new ValueTask<FlushResult>(this, _core.Version);
    }

    // The connection is arming this writer's flush, past its guards and with something staged: the
    // caller's value task, ready before the arm - off the reactor, the flush can complete before
    // FlushAsync returns.
    void IFlushListener.OnParking()
    {
        _core.Reset();

        // A token to watch, or a cancel that came after FlushAsync looked. This runs past the in-progress guard, so a
        // cancel it does not see found the guard taken, and its release waits for this flush to arm.
        if (_flushToken.CanBeCanceled || CancelAsked)
        {
            Watch();
        }
    }

    // The connection's flush completed while this writer was parked on it - inline on the reactor
    // for a send, on the releasing thread for a flush its connection closed under. Not for one whose
    // caller was let go already (LetGo).
    void IFlushListener.OnFlushDone()
    {
        EndWatch();

        // IsCompleted must include a closed connection, exactly as both synchronous paths above
        // report it. This one did not, so a flush that PARKED on a real send and was then released
        // by teardown told the caller the pipe was still open - and a caller doing the ordinary
        // "write until IsCompleted" loop kept producing against a peer that had gone, which is the
        // unbounded growth TcpConnection.DropStaged warns about.
        //
        // A cancel asked for before the send completed is this flush's to report; its token is not: the flush is done.
        _core.SetResult(new FlushResult(TakeCancel(), _completed || _conn.IsClosed));
    }

    /// <summary>
    /// Ends the flush that waits, or else the next one, with a result marked canceled, from any thread. What the flush
    /// handed to the kernel is still sent, once: a send the kernel completes within a turn of the connection's reactor
    /// reports the cancel itself, as ever, and the caller of one still going after that - to a peer that stopped reading
    /// - is let go then. Until such a send is done, every write and flush is refused, as while any flush is in flight.
    /// </summary>
    public override void CancelPendingFlush()
    {
        Volatile.Write(ref _cancelRequested, 1);   // before the release, which looks for it
        PostRelease();
    }

    public override void Complete(Exception? exception = null) => _completed = true;

    private bool CancelAsked => Volatile.Read(ref _cancelRequested) != 0;

    // Read first: the exchange only when there is a cancel to take, so a flush that ends without one costs a load.
    private bool TakeCancel() => CancelAsked && Interlocked.Exchange(ref _cancelRequested, 0) != 0;

    private static readonly Action<object?> s_postRelease = static writer => ((TcpConnectionPipeWriter)writer!).PostRelease();

    private static readonly Action<object?> s_release = static writer => ((TcpConnectionPipeWriter)writer!).Release(turnEnded: false);

    private static readonly Action<object?> s_turnEnded = static writer => ((TcpConnectionPipeWriter)writer!).Release(turnEnded: true);

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Watch()
    {
        if (_flushToken.CanBeCanceled)
        {
            _flushWatched = true;
            _flushCancellation = _flushToken.UnsafeRegister(s_postRelease, this);   // one canceled already calls back now: it only posts
        }

        if (CancelAsked)
        {
            PostRelease();
        }
    }

    private void EndWatch()
    {
        if (_flushWatched)
        {
            _flushWatched = false;
            _flushCancellation.Unregister();   // never waits: a callback already running only posts the release
            _flushCancellation = default;
        }
    }

    // Any thread: a cancel, or a canceled token, asks the reactor serving the connection to let the caller of the flush in
    // flight go - followed through the connection's host wherever it moves to (TcpConnection.RingHost).
    private void PostRelease() => _conn.RingHost.ScheduleOnReactor(s_release, this);

    // On the reactor serving the connection, where the flush's own completion runs, so the two never race. The caller is
    // let go once the kernel has had the send for a whole turn of the reactor: a send it completes at once is reported by
    // its own completion, as it always was, and a write right after that is not refused - by a handler resumed here
    // above all, which would otherwise write before the send was even submitted.
    private void Release(bool turnEnded)
    {
        bool sawSend = false;
        if (turnEnded)
        {
            _turnPending = false;
            sawSend = _turnSawSend;
        }
        else if (_turnPending)
        {
            return;   // the turn being waited out looks again when it ends
        }

        bool byToken = _flushToken.IsCancellationRequested;
        if (!IsValid() || (!byToken && !CancelAsked))
        {
            return;   // another life's, or nothing asks any more: the flush took its cancel, or the next one will
        }

        int where = _conn.FlushOf(this);
        if (where == 0)
        {
            return;   // no flush of this writer's in flight: a cancel ends the next one, a token is its own flush's
        }

        if (where == 2 && sawSend && _turnVersion == _core.Version)
        {
            LetGo(byToken);
            return;
        }

        // Not yet. A send the kernel has now was staged before the turn's timeout, so the turn's wait submits it first.
        _turnSawSend = where == 2;
        _turnVersion = _core.Version;
        WaitATurn();
    }

    // The kernel has had the send for a turn and it goes on: the caller hears now, and the send's completion tells nobody.
    private void LetGo(bool byToken)
    {
        if (byToken)
        {
            CancellationToken token = _flushToken;
            _conn.DetachFlush();
            EndWatch();
            _core.SetException(new OperationCanceledException(token));
        }
        else if (TakeCancel())
        {
            _conn.DetachFlush();
            EndWatch();
            _core.SetResult(new FlushResult(isCanceled: true, isCompleted: _completed || _conn.IsClosed));
        }
    }

    private void WaitATurn()
    {
        try
        {
            _conn.RingHost.SubmitTimeout(1, _turnEnd ??= new TurnEnd(this));
            _turnPending = true;
        }
        catch (ObjectDisposedException)
        {
            // The reactor is stopping, and the stop ends the flush: its close, or its send's failure, tells the caller.
        }
    }

    // A turn of the reactor: the timeout completes once the reactor's next wait has submitted what this turn staged, and
    // the release goes on past the batch it completes in, where a send that completed at once has told its caller.
    private sealed class TurnEnd(TcpConnectionPipeWriter writer) : IRingCompletion
    {
        public void Complete(int result) => writer._conn.RingHost.ScheduleOnReactor(s_turnEnded, writer);
    }

    // IValueTaskSource<FlushResult> - forwards to the core armed in FlushAsync.
    FlushResult IValueTaskSource<FlushResult>.GetResult(short token) => _core.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource<FlushResult>.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource<FlushResult>.OnCompleted(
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
