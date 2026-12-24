namespace ioxide.file;

/// <summary>
/// The reads of one owner, one at a time, and the release of what they read with. A release waits for the end of the read
/// in flight: the ring takes a read only at the end of the reactor's pass, and until it has completed a closed descriptor's
/// number, or freed memory, can become somebody else's. A reactor that failed completes none, so that release never comes.
/// </summary>
internal sealed class RingRead(object owner, IRingHost host, Action release) : IRingCompletion
{
    private const int Idle = 0, Reading = 1, Disposed = 2;   // the last two can both be set

    private readonly RingOpSource _read = new();
    private int _state;

    public ValueTask<int> ReadAsync(int fd, nint buffer, int length, long offset)
    {
        int state = Interlocked.CompareExchange(ref _state, Reading, Idle);
        ObjectDisposedException.ThrowIf((state & Disposed) != 0, owner);
        if (state == Reading)
        {
            throw new InvalidOperationException($"A read is already in flight on this {owner.GetType().Name}.");
        }

        try
        {
            ValueTask<int> pending = _read.Prepare();
            host.SubmitRead(fd, buffer, length, offset, this);
            return pending;
        }
        catch
        {
            if (EndRead())
            {
                release();
            }
            throw;
        }
    }

    // The state first, as the caller may read again once it is resumed; the release last, as it looks at the buffer then.
    void IRingCompletion.Complete(int result)
    {
        bool disposed = EndRead();
        try
        {
            _read.Complete(result);
        }
        finally
        {
            if (disposed)
            {
                release();
            }
        }
    }

    // True if the owner was disposed during the read, which leaves the release to its end.
    private bool EndRead() => (Interlocked.And(ref _state, ~Reading) & Disposed) != 0;

    public void Dispose()
    {
        if (Interlocked.Or(ref _state, Disposed) == Idle)
        {
            release();
        }
    }
}
