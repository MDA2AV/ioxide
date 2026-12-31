using System.Buffers;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace ioxide.http3;

/// <summary>
/// Pull surface for a streaming request body, handed to a handler that takes one: the connection
/// loop pushes body chunks in, the handler pulls with
/// <see cref="ReadAsync"/>. An empty chunk means the body ended whole, at its fin. A body cut off -
/// its stream reset or its connection closed first, or short of the request's content-length
/// (RFC 9114 4.1.2) - ends with an <see cref="IOException"/> instead, so it cannot pass for a whole one.
///
/// Every request is handed a reader, with or without a body; one without reads empty at once.
/// Whether there is one to read is <see cref="Http3Request.HasBody"/>, known before the first read.
///
/// Backpressure is real, not buffered-and-prayed: the request stream is flow-control paced, and
/// each chunk is credited back to the peer's window only as it is handed to the handler - a slow
/// consumer freezes the window and the PEER stops sending, so the sink never holds more than a
/// window's worth (256 KB by engine default) on top of what came with the request's fields.
///
/// Contract: single consumer, on any thread (a read made off the reactor is served on it), and each
/// ReadAsync invalidates the previous chunk's memory (its pooled buffer is recycled).
/// </summary>
public sealed class Http3BodyReader : IValueTaskSource<ReadOnlyMemory<byte>>
{
    private readonly Http3Connection _owner;
    private readonly long _streamId;

    private readonly Queue<(byte[] Buf, int Len, int Owed)> _chunks = new();   // Owed: what was not credited on arrival
    private byte[]? _handedOut;
    private bool _ended;
    private Exception? _fault;   // what the end is reported as, when the body was cut off
    private bool _armed;

    private ManualResetValueTaskSourceCore<ReadOnlyMemory<byte>> _core = new()
    {
        RunContinuationsAsynchronously = false,
    };

    internal Http3BodyReader(Http3Connection owner, long streamId)
    {
        _owner = owner;
        _streamId = streamId;
    }

    /// <summary>
    /// Next body chunk; empty = the body ended whole. Throws <see cref="IOException"/> in place of
    /// the end when it was cut off. The returned memory is valid until the next ReadAsync call (or
    /// handler return), whichever comes first.
    /// </summary>
    public ValueTask<ReadOnlyMemory<byte>> ReadAsync()
    {
        if (_owner.OffReactor)
        {
            return ReadOnReactor();
        }

        ReleaseHandedOut();

        if (_chunks.TryDequeue(out (byte[] Buf, int Len, int Owed) chunk))
        {
            _handedOut = chunk.Buf;
            _owner.CreditBody(_streamId, chunk.Owed);   // consumption opens the peer's window
            return new ValueTask<ReadOnlyMemory<byte>>(chunk.Buf.AsMemory(0, chunk.Len));
        }

        if (_ended)
        {
            return _fault is null ? default : ValueTask.FromException<ReadOnlyMemory<byte>>(_fault);
        }

        _core.Reset();
        _armed = true;
        return new ValueTask<ReadOnlyMemory<byte>>(this, _core.Version);
    }

    // Body bytes (reactor thread - the span dies at return, so copy into a pooled buffer). Never
    // completes the reader inline: the wake is deferred to FireIfReady, so a resumed handler can't
    // re-enter it mid-read.
    internal void Push(ReadOnlySpan<byte> data, int owed)
    {
        if (data.IsEmpty)
        {
            return;
        }
        byte[] buf = ArrayPool<byte>.Shared.Rent(data.Length);
        data.CopyTo(buf);
        _chunks.Enqueue((buf, data.Length, owed));
        if (_armed)
        {
            _owner.NoteBodyWake(this);
        }
    }

    // A body that will not arrive whole - malformed, or its stream gone before the fin: the chunks
    // already queued still read, then the end throws. One that already ended whole stays whole.
    internal void Fail(string reason)
    {
        if (_ended)
        {
            return;
        }
        _fault = new IOException(reason);
        End();
    }

    // End of body: the fin, or a cut one once Fail or Abort has said so. Idempotent.
    internal void End()
    {
        if (_ended)
        {
            return;
        }
        _ended = true;
        if (_armed)
        {
            _owner.NoteBodyWake(this);
        }
    }

    // The queue and the window credit belong to the reactor, so a read from another thread is made
    // there. Out of line, so the on-reactor read compiles as it did before the check.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private async ValueTask<ReadOnlyMemory<byte>> ReadOnReactor()
    {
        await new ReactorSwitch(_owner.Reactor);
        return await ReadAsync();
    }

    // The deferred wake: complete a parked ReadAsync now that the engine layers have unwound.
    internal void FireIfReady()
    {
        if (!_armed)
        {
            return;
        }
        if (_chunks.TryDequeue(out (byte[] Buf, int Len, int Owed) chunk))
        {
            _armed = false;
            _handedOut = chunk.Buf;
            _owner.CreditBody(_streamId, chunk.Owed);
            _core.SetResult(chunk.Buf.AsMemory(0, chunk.Len));
        }
        else if (_ended)
        {
            _armed = false;
            if (_fault is null)
            {
                _core.SetResult(default);
            }
            else
            {
                _core.SetException(_fault);
            }
        }
    }

    // Handler finished: recycle everything, the chunk it held included.
    internal void Drop()
    {
        End();
        ReleaseHandedOut();
        DropQueued();
    }

    // The connection went away under a running handler: the chunk it holds stays its own until its
    // next read or its return, so only what it was never handed goes back now. A body that had not
    // ended, or loses bytes here, was cut off, and its end has to say so.
    internal void Abort()
    {
        if (!_ended || _chunks.Count > 0)
        {
            _fault ??= new IOException("the request body was cut off: its connection closed");
        }
        End();
        DropQueued();
    }

    private void DropQueued()
    {
        int owed = 0;
        while (_chunks.TryDequeue(out (byte[] Buf, int Len, int Owed) chunk))
        {
            owed += chunk.Owed;
            ArrayPool<byte>.Shared.Return(chunk.Buf);
        }
        _owner.CreditBody(_streamId, owed);   // unread bytes hold the connection window until credited
    }

    private void ReleaseHandedOut()
    {
        if (_handedOut is not null)
        {
            ArrayPool<byte>.Shared.Return(_handedOut);
            _handedOut = null;
        }
    }

    // IValueTaskSource<ReadOnlyMemory<byte>> - completes on the reactor thread only; strip the
    // context-post so resumes stay inline.
    ReadOnlyMemory<byte> IValueTaskSource<ReadOnlyMemory<byte>>.GetResult(short token) => _core.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource<ReadOnlyMemory<byte>>.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource<ReadOnlyMemory<byte>>.OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags)
    {
        _core.OnCompleted(continuation, state, token,
            flags & ~ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
    }
}
