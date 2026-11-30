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
/// from any thread, while what it sends goes on; a <see cref="FlushAsync"/> made meanwhile waits for that send.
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

    // The reactor's, for Release: the turn it waits out before it lets a caller go, whether the kernel had the flush in
    // flight when that turn began, and since when it has seen it there.
    private TurnEnd? _turnEnd;
    private bool _turnPending;
    private bool _turnSawSend;
    private short _turnVersion;
    private long _turnFromMs;

    // The send a caller was let go of, in the connection's listener slot in this writer's place until it completes.
    private LetGoSend? _letGoSend;

    // Zero-copy (TcpOptions.ZeroCopySend): a send the kernel took whole holds the slab until its notification, which
    // follows the peer's ACK. Release waits that long for it at most, looking every millisecond, before it lets the
    // caller go: past an ACK a peer delays (40 ms on Linux), and short for one whose window stays shut.
    private const int NotificationWaitMs = 50;
    private const long NotificationLookNs = 1_000_000;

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

    /// <summary>
    /// Sends what was written and waits until it is sent, or until <see cref="CancelPendingFlush"/> or
    /// <paramref name="cancellationToken"/> ends the wait. Made while a send whose wait was ended still goes, it waits for
    /// that send: once it returns, writes are taken again.
    /// </summary>
    public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
    {
        if (TakeCancel())
        {
            return new ValueTask<FlushResult>(new FlushResult(isCanceled: true, isCompleted: _completed || _conn.IsClosed));
        }

        _unflushed = 0;
        _flushToken = cancellationToken;   // watched once the flush waits (OnParking)

        int flush = _conn.FlushOrPark(this);
        if (flush == TcpConnection.FlushParked)
        {
            // The arm reset the core first (OnParking), so the version is read after it.
            return new ValueTask<FlushResult>(this, _core.Version);
        }

        return flush == TcpConnection.FlushOver
            ? new ValueTask<FlushResult>(new FlushResult(isCanceled: false, isCompleted: _completed || _conn.IsClosed))
            : FlushBusy();
    }

    // The in-progress guard is held: by a send this writer's caller was let go of, which a flush waits for as a Pipe's
    // flush waits for its reader, or by a flush made alongside this one, which is refused.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private ValueTask<FlushResult> FlushBusy()
    {
        LetGoSend? send = _letGoSend;
        if (send is not null && Volatile.Read(ref send.State) == LetGoSend.Abandoned)
        {
            _core.Reset();
            if (_flushToken.CanBeCanceled)
            {
                WatchToken();   // before the wait is published: whatever ends it finds the registration to undo
            }

            if (Interlocked.CompareExchange(ref send.State, LetGoSend.Rejoined, LetGoSend.Abandoned) == LetGoSend.Abandoned)
            {
                // A cancel that came while nobody waited on the send found nothing to end: it asks again.
                if (CancelAsked || _flushToken.IsCancellationRequested)
                {
                    PostRelease();
                }
                return new ValueTask<FlushResult>(this, _core.Version);
            }

            EndWatch();   // completed meanwhile
        }

        // Completed since, or never let go of: its completion let go of the guard before it said so, so one more look.
        int flush = _conn.FlushOrPark(this);
        if (flush == TcpConnection.FlushBusy)
        {
            throw new InvalidOperationException("FlushAsync already in progress.");
        }

        return flush == TcpConnection.FlushParked
            ? new ValueTask<FlushResult>(this, _core.Version)
            : new ValueTask<FlushResult>(new FlushResult(isCanceled: false, isCompleted: _completed || _conn.IsClosed));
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
    // caller was let go already: that one's goes to LetGoSend.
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
    /// handed to the kernel is still sent, once. A send the kernel completes within a turn of the connection's reactor
    /// reports the cancel itself, as ever, and so does one sent with <see cref="TcpOptions.ZeroCopySend"/> whose
    /// notification comes within 50 ms of that; the caller of any other send still going is let go then, a large flush to
    /// a peer that reads as much as one to a peer that stopped reading. Until that send is done, writes are refused, as
    /// while any flush is in flight, and <see cref="FlushAsync"/> waits for it.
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
            WatchToken();
        }

        if (CancelAsked)
        {
            PostRelease();
        }
    }

    private void WatchToken()
    {
        EndWatch();   // one left by an arm that threw past OnParking (BuildIovec's allocation) is undone first
        _flushWatched = true;
        _flushCancellation = _flushToken.UnsafeRegister(s_postRelease, this);   // one canceled already calls back now: it only posts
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

        // The flush a caller waits on: this writer's own, or a send it was let go of that a FlushAsync waits for again.
        LetGoSend? rejoined = null;
        if (_letGoSend is { } send)
        {
            int state = Volatile.Read(ref send.State);
            if (state == LetGoSend.Abandoned)
            {
                return;   // nobody waits on the send in flight: a cancel ends the next flush, a token is its own flush's
            }
            if (state == LetGoSend.Rejoined)
            {
                rejoined = send;
            }
        }

        int where = _conn.FlushOf(rejoined ?? (IFlushListener)this);
        if (where == 0)
        {
            return;   // no flush of this writer's in flight: a cancel ends the next one, a token is its own flush's
        }

        if (where == 2 && sawSend && _turnVersion == _core.Version)
        {
            // Zero-copy: the kernel has taken the send whole and holds only the slab, until its notification. Waited for,
            // so the cancel is still the flush's to report and the write after it is taken.
            if (_conn.AwaitingNotification && Environment.TickCount64 - _turnFromMs < NotificationWaitMs)
            {
                WaitATurn(NotificationLookNs);
                return;
            }

            LetGo(byToken, rejoined);
            return;
        }

        // Not yet. A send the kernel has now was staged before the turn's timeout, so the turn's wait submits it first.
        _turnSawSend = where == 2;
        _turnVersion = _core.Version;
        _turnFromMs = Environment.TickCount64;
        WaitATurn(1);
    }

    // The kernel has had the send for a turn and it goes on: the caller hears now, and the send's completion goes to the
    // writer's stand-in, which tells a FlushAsync made meanwhile, or nobody.
    private void LetGo(bool byToken, LetGoSend? rejoined)
    {
        if (!byToken && !TakeCancel())
        {
            return;
        }

        CancellationToken token = _flushToken;
        if (rejoined is not null)
        {
            Volatile.Write(ref rejoined.State, LetGoSend.Abandoned);   // let go again; the slot names it already
        }
        else
        {
            LetGoSend send = _letGoSend ??= new LetGoSend(this);
            Volatile.Write(ref send.State, LetGoSend.Abandoned);
            _conn.DetachFlush(send);
        }

        EndWatch();
        if (byToken)
        {
            _core.SetException(new OperationCanceledException(token));
        }
        else
        {
            _core.SetResult(new FlushResult(isCanceled: true, isCompleted: _completed || _conn.IsClosed));
        }
    }

    // A send whose caller was let go has completed, and the guard is free again: a FlushAsync that waits on it returns.
    private void LetGoSendDone()
    {
        if (Interlocked.Exchange(ref _letGoSend!.State, LetGoSend.Done) == LetGoSend.Rejoined)
        {
            EndWatch();
            _core.SetResult(new FlushResult(TakeCancel(), _completed || _conn.IsClosed));
        }
    }

    private void WaitATurn(long nanoseconds)
    {
        try
        {
            _conn.RingHost.SubmitTimeout(nanoseconds, _turnEnd ??= new TurnEnd(this));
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

    // The send a caller was let go of (LetGo), named in the connection's listener slot in the writer's place until it
    // completes, so that a FlushAsync made meanwhile can wait for it (FlushBusy) and its completion tells that one.
    private sealed class LetGoSend(TcpConnectionPipeWriter writer) : IFlushListener
    {
        // Abandoned: nobody waits on it. Rejoined: a FlushAsync does. Done: it has completed. Moved off Abandoned by a
        // FlushAsync or by the completion, whichever exchanges first; onto it only on the reactor, by LetGo.
        internal const int Abandoned = 0, Rejoined = 1, Done = 2;

        internal int State = Done;

        public void OnParking() { }

        public void OnFlushDone() => writer.LetGoSendDone();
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
