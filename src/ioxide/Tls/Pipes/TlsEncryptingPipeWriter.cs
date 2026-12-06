using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace ioxide.tls;

/// <summary>
/// The write half when the kernel is <b>not</b> encrypting: plaintext is staged here, BoringSSL turns
/// it into records on flush, and the records go into the connection's slab.
///
/// The counterpart is <see cref="TcpConnectionPipeWriter"/>, which is what a kTLS-TX connection
/// uses - there, plaintext goes straight into the slab and the kernel makes the records on send.
/// This class is the entire difference between the two worlds on the write side, and the reason
/// <see cref="TlsConnectionDualPipe"/> can be a composer rather than a hierarchy.
/// </summary>
/// <remarks>
/// The staging buffer is the copy kTLS avoids. SSL_write needs the plaintext contiguously, so it
/// cannot be handed the slab directly - but BIO_read afterwards writes the records straight into
/// the slab, so there is exactly one extra pass over the bytes, not two.
///
/// The session belongs to the reactor, so a flush or a completion from another thread is handed to
/// it rather than encrypting where it was called. Once the reactor has stopped, such a flush
/// reports the writer completed instead of waiting for it.
/// </remarks>
public sealed class TlsEncryptingPipeWriter : PipeWriter, IValueTaskSource<FlushResult>
{
    private readonly TcpConnection _conn;
    private readonly int _generation;   // the connection's life this writer is for: a cancel ends that one only
    private readonly TlsSession _tls;

    private byte[] _staging;
    private int _staged;
    private bool _completed;

    // One flush at a time, so one reused completion serves every flush that has to wait.
    private ManualResetValueTaskSourceCore<FlushResult> _core = new()
    {
        RunContinuationsAsynchronously = false,
    };
    private ValueTaskAwaiter _pendingFlush;
    private readonly Action _onFlushDone;
    private readonly Action _flushOnReactor;

    // A faulted Complete asked for on another thread, ahead of getting to the reactor.
    private Exception? _completeFault;

    public TlsEncryptingPipeWriter(TcpConnection connection, TlsSession session)
    {
        _conn = connection ?? throw new ArgumentNullException(nameof(connection));
        _generation = connection.Generation;
        _tls = session ?? throw new ArgumentNullException(nameof(session));
        _staging = ArrayPool<byte>.Shared.Rent(16 * 1024);
        _onFlushDone = OnFlushDone;
        _flushOnReactor = FlushOnReactor;
    }

    public override bool CanGetUnflushedBytes => true;

    public override long UnflushedBytes => _staged;

    public override Memory<byte> GetMemory(int sizeHint = 0)
    {
        ThrowIfCompleted();
        Ensure(sizeHint);
        return _staging.AsMemory(_staged);
    }

    public override Span<byte> GetSpan(int sizeHint = 0)
    {
        ThrowIfCompleted();
        Ensure(sizeHint);
        return _staging.AsSpan(_staged);
    }

    public override void Advance(int bytes)
    {
        ThrowIfCompleted();
        _staged += bytes;
    }

    /// <summary>
    /// Encrypts and sends what was written. <paramref name="cancellationToken"/> is ignored: to end a wait, abort the
    /// connection (<see cref="CancelPendingFlush"/> or <see cref="TcpConnection.Abort()"/>). After <see cref="Complete"/>
    /// it sends nothing and returns completed, as the kTLS half does: a <see cref="Pipe"/>'s writer doesn't throw there
    /// either.
    /// </summary>
    public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
    {
        if (_completed)
        {
            return new ValueTask<FlushResult>(new FlushResult(isCanceled: false, isCompleted: true));
        }

        // SSL_write must not overlap the reactor's SSL_read on this session (#249), so a flush from
        // another thread encrypts and sends on the reactor, the way a plaintext flush sends from it.
        if (!_conn.Reactor.OnReactorThread)
        {
            // As a continuation, through the host, which takes it wherever the connection is by then: a reactor that
            // has stopped, or stops before running it, hands it to the thread pool instead of dropping it, so the caller
            // hears of the stop rather than waiting forever.
            _core.Reset();
            _conn.RingHost.ScheduleOnReactor(ReactorSwitch.Resume, _flushOnReactor);
            return new ValueTask<FlushResult>(this, _core.Version);
        }

        if (TryFlush(out FlushResult result))
        {
            return new ValueTask<FlushResult>(result);
        }

        _core.Reset();
        _pendingFlush.UnsafeOnCompleted(_onFlushDone);
        return new ValueTask<FlushResult>(this, _core.Version);
    }

    // Encrypts what is staged and starts the connection's flush: true, with its result, when that
    // finished at once; false when it waits in _pendingFlush.
    private bool TryFlush(out FlushResult result)
    {
        if (_staged > 0)
        {
            _tls.WriteEncrypted(_conn, _staging.AsSpan(0, _staged));
            _staged = 0;
        }

        ValueTask inner = _conn.FlushAsync();
        if (inner.IsCompletedSuccessfully)
        {
            result = new FlushResult(isCanceled: false, isCompleted: _completed || _conn.IsClosed);
            return true;
        }

        _pendingFlush = inner.GetAwaiter();
        result = default;
        return false;
    }

    // The flush a caller on another thread asked for, posted through the connection's host, which brings it to the
    // reactor serving the connection. A completion since, by the pipe's dispose, has already committed what was staged.
    // Anywhere else no reactor will have the connection any more: one stopped before it got here.
    private void FlushOnReactor()
    {
        try
        {
            Reactor reactor = _conn.Reactor;
            if (reactor.PostsClosed || !reactor.OnReactorThread)
            {
                _core.SetResult(Stopped());   // SSL_write is that reactor's alone (#249)
            }
            else if (_completed)
            {
                _core.SetResult(new FlushResult(isCanceled: false, isCompleted: true));
            }
            else if (TryFlush(out FlushResult result))
            {
                _core.SetResult(result);
            }
            else
            {
                _pendingFlush.UnsafeOnCompleted(_onFlushDone);
            }
        }
        catch (Exception e)
        {
            _core.SetException(e);
        }
    }

    // A flush once the reactor has stopped, which touches neither the session nor the connection.
    // Nothing will encrypt or send what is staged, so it is dropped rather than left to grow under a
    // writer that keeps going, and the writer is reported completed, as TcpConnectionPipeWriter, the
    // kTLS half, reports it over a connection the stop closed.
    private FlushResult Stopped()
    {
        _staged = 0;
        return new FlushResult(isCanceled: false, isCompleted: true);
    }

    // Completion of a flush that waited - runs inline on the reactor. A completion that came meanwhile ends the writing
    // now that the slab is free, before the caller resumes: what it does next, the pipe's dispose included, finds the
    // close_notify on its way and the session done with.
    private void OnFlushDone()
    {
        _pendingFlush.GetResult();

        if (_endAfterFlush is { } end)
        {
            _endAfterFlush = null;
            End(ReferenceEquals(end, NoFault) ? null : end);
        }

        _core.SetResult(new FlushResult(isCanceled: false, _completed || _conn.IsClosed));
    }

    /// <summary>
    /// Ends the connection as TLS asks, then aborts it (<see cref="TcpConnection.Abort()"/>): a close_notify after what was
    /// flushed, nothing more encrypted, reads ended, and the FIN after the close_notify. A flush waiting on it ends with the
    /// connection closed. A writer kept past its connection's life ends nothing.
    /// </summary>
    public override void CancelPendingFlush() => _tls.CancelEnd();

    /// <summary>
    /// Ends the writing: what was written and not flushed is encrypted and goes out, then a close_notify, then the FIN,
    /// all through the connection's own send, behind any flush still in flight; the read side stays open. A faulted
    /// completion drops what was staged and sends no close_notify, only the FIN, so a failure isn't dressed up as a
    /// whole answer. From any thread: the session is the reactor's, so off it the completion is posted there.
    /// </summary>
    public override void Complete(Exception? exception = null)
    {
        if (_completed)
        {
            return;
        }

        // Encrypting is the reactor's, so from another thread it runs there. If the pipe's dispose gets there first, it
        // completes the writer itself - unless this one was faulted, which it knows before it is posted: across a move the
        // dispose can overtake it.
        if (!_conn.Reactor.OnReactorThread)
        {
            if (exception is not null)
            {
                Volatile.Write(ref _completeFault, exception);
            }
            _conn.RingHost.ScheduleOnReactor(s_complete, this);
            return;
        }

        CompleteOnReactor(exception);
    }

    private static readonly Action<object?> s_complete = static state => ((TlsEncryptingPipeWriter)state!).CompleteOnReactor(null);

    private void CompleteOnReactor(Exception? exception)
    {
        if (_completed)
        {
            return;
        }
        exception ??= Volatile.Read(ref _completeFault);
        _completed = true;

        if (!_conn.Reactor.OnReactorThread)
        {
            DropStaging();   // the reactor has stopped: nothing will encrypt or send any more
            return;
        }

        // A flush of this writer's is still in flight, and the slab is its until it is done: the end follows it.
        if (_conn.FlushOutstanding && _conn.Generation == _generation)
        {
            _endAfterFlush = exception ?? NoFault;
            return;
        }

        End(exception);
    }

    // The end, on the reactor with no flush in flight: what is staged, then the close_notify, into the slab, and one send
    // carries them, with the FIN behind it. Faulted: nothing more but the FIN. A connection already closed or aborted, or
    // a session already disposed, gets nothing from here: the transport's own ending is the end, and nothing encrypted
    // now could be sent, while it would spend a sequence number the client then misses.
    private void End(Exception? exception)
    {
        if (_conn.Generation != _generation || _conn.IsClosed || _tls.IsDisposed)
        {
            DropStaging();
            return;
        }

        bool closeNotify = false;
        if (exception is null)
        {
            try
            {
                if (_staged > 0)
                {
                    _tls.WriteEncrypted(_conn, _staging.AsSpan(0, _staged));
                }
                closeNotify = _tls.StageCloseNotify(_conn);
            }
            catch (Exception e) when (e is IOException or InvalidOperationException)
            {
                // Best effort, because Complete is a notification and PipeWriter forbids it from throwing. Encrypting can
                // fail - the session is already dead, from a decrypt fault or a peer that vanished - and on a connection
                // being torn down there is nobody left to tell. Letting it escape aborted the caller's teardown mid-way
                // and leaked the SSL, its BIOs and the handle rooting the session.
            }
        }
        DropStaging();

        if (closeNotify)
        {
            _conn.MarkCloseNotifySettled();
        }
        _conn.EndWrites(sendStaged: exception is null, kernelCloseNotify: false);
    }

    // The end a completion left to the flush that was in flight (CompleteOnReactor).
    private Exception? _endAfterFlush;
    private static readonly Exception NoFault = new();

    private void DropStaging()
    {
        _staged = 0;
        if (_staging.Length > 0)
        {
            ArrayPool<byte>.Shared.Return(_staging);
            _staging = [];
        }
    }

    // After Complete the staging buffer is back in the pool and the session may already be
    // disposed - an unguarded flush would hand SSL_write a freed SSL*. Fail as a managed
    // exception on the offending caller, not as native corruption of the whole reactor.
    private void ThrowIfCompleted()
    {
        if (_completed)
        {
            throw new InvalidOperationException("The PipeWriter is completed; no further writes are allowed.");
        }
    }

    private void Ensure(int sizeHint)
    {
        int want = Math.Max(sizeHint, 1);
        if (_staging.Length - _staged >= want)
        {
            return;
        }

        // A TLS record carries at most 16 KiB of plaintext, but a caller may stage far more than
        // one record before flushing - SSL_write splits it into records itself.
        int size = Math.Max(_staging.Length * 2, _staged + want);
        byte[] grown = ArrayPool<byte>.Shared.Rent(size);
        _staging.AsSpan(0, _staged).CopyTo(grown);
        ArrayPool<byte>.Shared.Return(_staging);
        _staging = grown;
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
        // Completes on the reactor thread, or on the thread pool once it has stopped - strip the
        // context-post so resumes stay inline.
        _core.OnCompleted(continuation, state, token,
            flags & ~ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
    }
}
