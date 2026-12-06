using System.IO.Pipelines;
using System.Threading.Tasks.Sources;
// ReSharper disable SuggestVarOrType_BuiltInTypes

namespace ioxide;

/// <summary>
/// Adapts the <see cref="TcpConnection"/> write API to a <see cref="PipeWriter"/>. Writes go straight
/// into the connection's slab; a parked flush is the connection's own flush listener instead of an
/// async state machine or a second value-task source (see <see cref="IFlushListener"/>), so the
/// adapter allocates nothing at steady state.
/// </summary>
/// <remarks>
/// <see cref="Complete"/> ends the writing on the socket, as completing a <see cref="Pipe"/>'s writer ends what its
/// reader gets: what was written goes out, the FIN after it, and the read side stays open.
/// </remarks>
public sealed class TcpConnectionPipeWriter : PipeWriter, IValueTaskSource<FlushResult>, IFlushListener
{
    private readonly TcpConnection _conn;
    private readonly int _generation;
    private readonly ioxide.tls.TlsSession? _tls;   // the writer of a kTLS-transmit session, whose writing ends with a close_notify

    private ManualResetValueTaskSourceCore<FlushResult> _core = new()
    {
        RunContinuationsAsynchronously = false,
    };

    // Completed at once, on any thread, which sends or drops what is staged; the rest of its end (the close_notify, the FIN)
    // runs once, on the reactor.
    private const int Open = 0, Completing = 1, Ended = 2;
    private int _state;
    private Exception? _completeFault;   // a faulted Complete's, until its end runs
    private long _unflushed;

    public TcpConnectionPipeWriter(TcpConnection connection)
        : this(connection, tls: null)
    {
    }

    // TlsConnectionDualPipe's writer under kTLS transmit: the kernel makes the records, Complete sends a close_notify ahead of
    // the FIN, and a cancel ends the TLS layer before the connection (TlsSession.CancelEnd).
    internal TcpConnectionPipeWriter(TcpConnection connection, ioxide.tls.TlsSession? tls)
    {
        _conn = connection ?? throw new ArgumentNullException(nameof(connection));
        _generation = connection.Generation;
        _tls = tls;
    }

    /// <summary>
    /// Whether the connection is still in the life this writer was made for. Connections are pooled: once this is
    /// false, the connection has ended and may already be serving another client.
    /// </summary>
    public bool IsValid() => _conn.Generation == _generation;

    public override bool CanGetUnflushedBytes => true;
    public override long UnflushedBytes => _unflushed;

    public override Memory<byte> GetMemory(int sizeHint = 0)
    {
        ThrowIfCompleted();
        return _conn.GetMemory(sizeHint);
    }

    public override Span<byte> GetSpan(int sizeHint = 0)
    {
        ThrowIfCompleted();
        return _conn.GetSpan(sizeHint);
    }

    public override void Advance(int bytes)
    {
        ThrowIfCompleted();
        _conn.Advance(bytes);   // first: a count it refuses is not counted
        _unflushed += bytes;
    }

    /// <summary>
    /// Sends what was written. <paramref name="cancellationToken"/> is ignored: to end a wait, abort the connection
    /// (<see cref="CancelPendingFlush"/> or <see cref="TcpConnection.Abort()"/>).
    /// </summary>
    public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
    {
        if (Completed)
        {
            return new ValueTask<FlushResult>(new FlushResult(isCanceled: false, isCompleted: true));   // Complete sent it
        }

        _unflushed = 0;

        if (_conn.TryFlushOrPark(this))
        {
            return new ValueTask<FlushResult>(new FlushResult(isCanceled: false, isCompleted: Completed || _conn.IsClosed));
        }

        // The arm reset the core first (OnParking), so the version is read after it.
        return new ValueTask<FlushResult>(this, _core.Version);
    }

    // The connection is arming this writer's flush, past its guards and with something staged: the
    // caller's value task, ready before the arm - off the reactor, the flush can complete before
    // FlushAsync returns.
    void IFlushListener.OnParking() => _core.Reset();

    // The connection's flush completed while this writer was parked on it - inline on the reactor
    // for a send, on the releasing thread for a flush its connection closed under.
    void IFlushListener.OnFlushDone()
    {
        // IsCompleted must include a closed connection, exactly as both synchronous paths above
        // report it. This one did not, so a flush that PARKED on a real send and was then released
        // by teardown told the caller the pipe was still open - and a caller doing the ordinary
        // "write until IsCompleted" loop kept producing against a peer that had gone, which is the
        // unbounded growth TcpConnection.DropStaged warns about.
        _core.SetResult(new FlushResult(isCanceled: false, Completed || _conn.IsClosed));
    }

    /// <summary>
    /// Aborts the connection (<see cref="TcpConnection.Abort()"/>): a flush waiting on it ends with the connection closed.
    /// The writer of a TLS pipe under kTLS transmit ends the TLS layer first: a close_notify after what was flushed, then
    /// the abort, whose FIN follows it. A writer kept past its connection's life aborts nothing.
    /// </summary>
    public override void CancelPendingFlush()
    {
        if (_tls is not null)
        {
            _tls.CancelEnd();
        }
        else
        {
            _conn.Abort(_generation);
        }
    }

    /// <summary>
    /// Ends the writing on the socket: what was written and not flushed goes out, then the FIN, behind any flush still in
    /// flight; the read side stays open. A faulted completion sends nothing more than the FIN, so it isn't dressed up as a
    /// whole answer. Under kTLS transmit a close_notify goes ahead of the FIN, once a clean completion's bytes are out.
    /// From any thread: off the connection's reactor what was written is flushed from there and the rest of the end is
    /// posted, and a Complete on the reactor that gets there first, as the TLS pipe's dispose, runs it. A writer kept past
    /// its connection's life ends nothing. Writing after it throws <see cref="InvalidOperationException"/>, as a
    /// <see cref="Pipe"/>'s writer does.
    /// </summary>
    public override void Complete(Exception? exception = null)
    {
        if (Volatile.Read(ref _state) == Open)
        {
            if (exception is not null)
            {
                Volatile.Write(ref _completeFault, exception);   // before the state, which publishes it
            }

            if (Interlocked.CompareExchange(ref _state, Completing, Open) == Open)
            {
                _unflushed = 0;
                if (!_conn.Reactor.OnReactorThread)
                {
                    // Flushed from here, as FlushAsync would be: a flush follows the connection's moves, which a post can't
                    // keep in order with the release or an abort posted after it.
                    if (IsValid())
                    {
                        _conn.SendOrDropStaged(send: exception is null);
                    }
                    _conn.RingHost.ScheduleOnReactor(s_end, this);
                    return;
                }
            }
        }

        if (_conn.Reactor.OnReactorThread)
        {
            RunEnd();
        }
    }

    private static readonly Action<object?> s_end = static state =>
    {
        if (Reactor.Current is not null)
        {
            ((TcpConnectionPipeWriter)state!).RunEnd();
        }
    };

    private bool Completed => Volatile.Read(ref _state) != Open;

    // Under kTLS transmit the session's end puts its close_notify ahead of the FIN.
    private void RunEnd()
    {
        if (Interlocked.CompareExchange(ref _state, Ended, Completing) != Completing || !IsValid())
        {
            return;
        }

        bool clean = Volatile.Read(ref _completeFault) is null;
        _conn.SendOrDropStaged(send: clean);
        if (_tls is not null)
        {
            _tls.EndWrites(default, closeNotify: clean);
        }
        else
        {
            _conn.ShutdownWrite();
        }
    }

    private void ThrowIfCompleted()
    {
        if (Completed)
        {
            throw new InvalidOperationException("Writing is not allowed after the writer was completed.");
        }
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
