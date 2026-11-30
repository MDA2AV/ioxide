using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;
using ioxide.utils;

namespace ioxide;

/// <summary>
/// Adapts a <see cref="TcpConnection"/> to <see cref="Stream"/> so stream-based APIs - notably
/// <c>SslStream</c> for portable TLS - can run over the ring. Reads copy recv slices into the
/// caller's buffer and return each ring buffer once drained; writes stage into the connection's
/// slab and flush. Allocation-free at steady state: read and write chain onto the connection's
/// value-task sources instead of an async state machine, preserving inline resume. The one cost
/// the <see cref="Stream"/> contract forces is a copy into the caller's buffer (the raw API and
/// the pipe adapter expose ring memory directly). Single reader, single writer, on any thread: reads complete on the
/// connection's reactor.
/// </summary>
/// <remarks>
/// A write whose bytes the connection gives up - it has closed, or closes before they go - fails with an
/// <see cref="IOException"/>, as a <c>NetworkStream</c>'s does once its socket refuses them, and so does every write
/// after it. The connection says so only through <see cref="TcpConnection.IsClosed"/>, which the pipe writer turns into
/// <c>FlushResult.IsCompleted</c>; a <see cref="Stream"/> has nothing but an exception to say it with, and without one a
/// writer that loops until a write throws (server-sent events, a log tail, an <c>SslStream</c> on this stream) never
/// stopped (#674). The exception carries no inner <c>SocketException</c>.
///
/// The peer's FIN lets one write past, as a <c>NetworkStream</c>'s kernel does: it takes the first write after a FIN,
/// and fails only those after the RST that write draws. So the first write after the peer's FIN completes and the next
/// fails, and an <c>SslStream</c> still writes its TLS 1.3 session tickets (one write) to a client that sent and closed
/// at once, and reads what that client sent. After a reset, a failed send, a timeout or any other close, the first write
/// fails. Unlike over a <c>NetworkStream</c>, nothing written after a FIN reaches the peer, the write let past it
/// included: ioxide ends the connection on its peer's FIN, also when the peer has only shut its sending side and still
/// reads (#164).
///
/// A write completes once the kernel has its bytes, as a <c>NetworkStream</c>'s does. Under
/// <see cref="TcpOptions.ZeroCopySend"/> it waits until the kernel lets go of them, which a reset does too: a write
/// waiting then completes, and the next fails. <see cref="FlushAsync(CancellationToken)"/> stays quiet, as a
/// <c>NetworkStream</c>'s does. Reads are unchanged: the peer's close reads as 0.
/// </remarks>
public sealed class TcpConnectionStream : Stream, IValueTaskSource<int>, IValueTaskSource, IRecvBufferHolder
{
    private readonly TcpConnection _conn;

    // Read: lazy snapshot consumption - hold the current snapshot and the slice being copied out.
    private RecvSnapshot _snap;
    private bool _haveSnap;
    private SpscRecvRing.Item _cur;
    private int _curOffset;
    private bool _haveCur;
    private bool _eof;

    private ManualResetValueTaskSourceCore<int> _readCore = new() { RunContinuationsAsynchronously = false };
    private ValueTaskAwaiter<RecvSnapshot> _pendingRead;
    private Memory<byte> _readBuffer;
    private readonly Action _onReadReady;

    // Closed by a receive-queue overflow, which dropped data: an error, never the clean end a peer's close is.
    private bool LostToOverflow => _eof && _conn.RecvOverflowed;

    // Write: a parked flush chains onto the connection's flush source.
    private ManualResetValueTaskSourceCore<bool> _writeCore = new() { RunContinuationsAsynchronously = false };
    private ValueTaskAwaiter _pendingFlush;
    private readonly Action _onFlushDone;
    private int _droppedBefore;   // the connection's dropped flushes as the parked one began
    private bool _passedFin;      // the one write let past the peer's FIN has gone (PassesFin)

    public TcpConnectionStream(TcpConnection connection)
    {
        _conn = connection ?? throw new ArgumentNullException(nameof(connection));

        // The slice being copied out is held across calls and returned only once drained, so a
        // caller that stops mid-buffer strands it. Registering lets the reactor reclaim it at
        // recycle even when Dispose never runs.
        _conn.BufferHolder = this;
        _onReadReady = OnReadReady;
        _onFlushDone = OnFlushDone;
    }

    public override bool CanRead => true;
    public override bool CanWrite => true;
    public override bool CanSeek => false;
    public override long Length => throw new NotSupportedException();
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    /// <summary>
    /// Returns the slice still being copied out, so a disposed stream does not hold ring memory
    /// until its connection is recycled.
    /// </summary>
    /// <remarks>
    /// This type inherited <see cref="Stream"/>'s do-nothing Dispose, which made the idiomatic
    /// spelling silently wrong: <c>new SslStream(new TcpConnectionStream(conn), leaveInnerStreamOpen:
    /// false)</c> disposes this on the way out and the held buffer stayed held anyway. An aborted
    /// handshake or a truncated record leaves one, which on a TLS listener is routine rather than
    /// exceptional.
    ///
    /// The reactor still reclaims at recycle (<see cref="IRecvBufferHolder"/>); this is the prompt
    /// path, and the release is idempotent, so the later reclaim finds nothing and does nothing.
    /// </remarks>
    protected override void Dispose(bool disposing)
    {
        ((IRecvBufferHolder)this).ReleaseHeldBuffers();
        base.Dispose(disposing);
    }

    void IRecvBufferHolder.ReleaseHeldBuffers()
    {
        // Terminal, like the reader's. _haveSnap otherwise survives with the PREVIOUS life's tail,
        // and SpscRecvRing.Reset only moves head/tail without clearing the items - so a read after
        // recycle would dequeue a stale entry, copy out another tenant's bytes, and on draining it
        // return a buffer id the group already holds.
        _haveSnap = false;
        _eof = true;

        if (_haveCur)
        {
            _haveCur = false;
            _conn.ReturnBuffer(in _cur);
        }
    }

    // -1 = nothing buffered, caller must await a fresh snapshot; >= 0 = bytes produced (0 = EOF).
    private int TryServe(Span<byte> destination)
    {
        while (true)
        {
            if (_haveCur)
            {
                int n = Math.Min(_cur.Len - _curOffset, destination.Length);
                _cur.AsSpan().Slice(_curOffset, n).CopyTo(destination);
                _curOffset += n;
                if (_curOffset >= _cur.Len)
                {
                    _conn.ReturnBuffer(in _cur);
                    _haveCur = false;
                }
                return n;
            }

            if (_haveSnap)
            {
                if (_conn.TryGetItem(_snap, out _cur))
                {
                    _curOffset = 0;
                    _haveCur = _cur.HasBuffer;   // skip metadata-only items
                    continue;
                }

                _haveSnap = false;
                bool closed = _snap.IsClosed;
                if (closed)
                {
                    _eof = true;
                    return 0;
                }
                return -1;
            }

            return _eof ? 0 : -1;
        }
    }

    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        if (buffer.IsEmpty)
        {
            return new ValueTask<int>(0);
        }

        while (true)
        {
            int served = TryServe(buffer.Span);
            if (served == 0 && LostToOverflow)
            {
                return ValueTask.FromException<int>(TcpConnection.RecvOverflowError());
            }
            if (served >= 0)
            {
                return new ValueTask<int>(served);
            }

            ValueTask<RecvSnapshot> pending = _conn.ReadAsync();
            if (!pending.IsCompletedSuccessfully)
            {
                _readBuffer = buffer;
                _readCore.Reset();
                _pendingRead = pending.GetAwaiter();
                _pendingRead.UnsafeOnCompleted(_onReadReady);
                return new ValueTask<int>(this, _readCore.Version);
            }

            _snap = pending.Result;
            _haveSnap = true;
        }
    }

    // Completion of a parked conn.ReadAsync - runs inline on the reactor.
    private void OnReadReady()
    {
        _snap = _pendingRead.GetResult();
        _haveSnap = true;

        while (true)
        {
            int served = TryServe(_readBuffer.Span);
            if (served == 0 && LostToOverflow)
            {
                _readCore.SetException(TcpConnection.RecvOverflowError());
                return;
            }
            if (served >= 0)
            {
                _readCore.SetResult(served);
                return;
            }

            ValueTask<RecvSnapshot> pending = _conn.ReadAsync();
            if (!pending.IsCompletedSuccessfully)
            {
                _pendingRead = pending.GetAwaiter();
                _pendingRead.UnsafeOnCompleted(_onReadReady);
                return;
            }

            _snap = pending.Result;
            _haveSnap = true;
        }
    }

    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        Span<byte> destination = _conn.GetSpan(1);   // full slab when empty
        if (buffer.Length > destination.Length)
        {
            return WriteMultiAsync(buffer);          // record larger than the slab - rare
        }

        buffer.Span.CopyTo(destination);
        _conn.Advance(buffer.Length);

        int dropped = _conn.FlushesDropped;
        ValueTask flush = _conn.FlushAsync();
        if (flush.IsCompletedSuccessfully)
        {
            // Already over: sent, nothing to send - or given up, a closed connection's flush dropping the bytes at once.
            return _conn.FlushesDropped == dropped || PassesFin() ? ValueTask.CompletedTask : ValueTask.FromException(ClosedError());
        }

        _droppedBefore = dropped;
        _writeCore.Reset();
        _pendingFlush = flush.GetAwaiter();
        _pendingFlush.UnsafeOnCompleted(_onFlushDone);
        return new ValueTask(this, _writeCore.Version);
    }

    // A flush ends the same way whether its bytes went or were given up, so the connection's count of dropped flushes
    // tells the two apart. IsClosed can't: the connection can close after a flush's bytes all went out.
    private void OnFlushDone()
    {
        _pendingFlush.GetResult();
        if (_conn.FlushesDropped != _droppedBefore && !PassesFin())
        {
            _writeCore.SetException(ClosedError());
            return;
        }

        _writeCore.SetResult(true);
    }

    // A write whose bytes the connection gave up fails, but for one: the first past the peer's FIN passes, as over a
    // NetworkStream, whose kernel takes the first write after a FIN and fails only those after the RST it draws. ioxide
    // ends the connection on the FIN (#164), so that write's bytes are dropped all the same.
    private bool PassesFin()
    {
        if (_passedFin || !_conn.ClosedByFin)
        {
            return false;
        }

        _passedFin = true;
        return true;
    }

    // Fallback for a single write larger than the slab: stage and flush in chunks.
    private async ValueTask WriteMultiAsync(ReadOnlyMemory<byte> buffer)
    {
        ReadOnlyMemory<byte> remaining = buffer;
        while (!remaining.IsEmpty)
        {
            Span<byte> destination = _conn.GetSpan(1);
            int n = Math.Min(destination.Length, remaining.Length);
            remaining.Span.Slice(0, n).CopyTo(destination);
            _conn.Advance(n);
            remaining = remaining.Slice(n);
            int dropped = _conn.FlushesDropped;
            await _conn.FlushAsync();
            if (_conn.FlushesDropped != dropped)
            {
                // Given up, and the rest would be: the write ends here, let past the peer's FIN or failed.
                if (PassesFin())
                {
                    return;
                }
                throw ClosedError();
            }
        }
    }

    private static IOException ClosedError()
        => new("Unable to write data to the transport connection: the connection has closed.");

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    // Quiet about a closed connection, as a NetworkStream's FlushAsync is: the writes above flush what they stage and
    // report the close themselves, so none of the stream's bytes are left here to lose. SslStream's DisposeAsync awaits
    // this one when its inner stream is left open, and would fail for every client that left.
    public override Task FlushAsync(CancellationToken cancellationToken) => _conn.FlushAsync().AsTask();

    public override void Flush() { }

    // Sync paths block on the async ones; SslStream's async APIs never reach these.
    public override int Read(byte[] buffer, int offset, int count) =>
        ReadAsync(buffer.AsMemory(offset, count)).AsTask().GetAwaiter().GetResult();

    public override void Write(byte[] buffer, int offset, int count) =>
        WriteAsync(buffer.AsMemory(offset, count)).AsTask().GetAwaiter().GetResult();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();

    // IValueTaskSource<int> - read; IValueTaskSource - write. The ValueTask's static type
    // (ValueTask<int> vs ValueTask) routes each call to the right core.
    int IValueTaskSource<int>.GetResult(short token) => _readCore.GetResult(token);
    ValueTaskSourceStatus IValueTaskSource<int>.GetStatus(short token) => _readCore.GetStatus(token);
    // Both cores complete on the reactor thread only - strip the context-post so resumes stay
    // inline.
    void IValueTaskSource<int>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _readCore.OnCompleted(continuation, state, token, flags & ~ValueTaskSourceOnCompletedFlags.UseSchedulingContext);

    void IValueTaskSource.GetResult(short token) => _writeCore.GetResult(token);
    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _writeCore.GetStatus(token);
    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _writeCore.OnCompleted(continuation, state, token, flags & ~ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
}
