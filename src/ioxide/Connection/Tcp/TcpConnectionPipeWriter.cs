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

    private bool _completed;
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
        if (_completed)
        {
            return new ValueTask<FlushResult>(new FlushResult(isCanceled: false, isCompleted: true));   // Complete sent it
        }

        _unflushed = 0;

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
        _core.SetResult(new FlushResult(isCanceled: false, _completed || _conn.IsClosed));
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
    /// From any thread: off the connection's reactor it is posted there. A writer kept past its connection's life ends
    /// nothing. Writing after it throws <see cref="InvalidOperationException"/>, as a <see cref="Pipe"/>'s writer does.
    /// </summary>
    public override void Complete(Exception? exception = null)
    {
        if (_completed)
        {
            return;
        }
        _completed = true;
        _unflushed = 0;

        if (_conn.Reactor.OnReactorThread)
        {
            End(exception);
        }
        else
        {
            _conn.RingHost.ScheduleOnReactor(s_end, (this, exception));
        }
    }

    private static readonly Action<object?> s_end = static state =>
    {
        (TcpConnectionPipeWriter writer, Exception? exception) = ((TcpConnectionPipeWriter, Exception?))state!;
        if (Reactor.Current is not null)
        {
            writer.End(exception);
        }
    };

    // A connection already closed or aborted gets nothing from here: the transport's own ending is the end. A faulted end
    // under kTLS rules the close_notify out, so the session's dispose doesn't send one behind a flush still out.
    private void End(Exception? exception)
    {
        if (IsValid() && !_conn.IsClosed)
        {
            if (_tls is not null && exception is not null)
            {
                _conn.MarkCloseNotifySettled();
            }
            _conn.EndWrites(sendStaged: exception is null, kernelCloseNotify: _tls is not null && exception is null);
        }
    }

    private void ThrowIfCompleted()
    {
        if (_completed)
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
