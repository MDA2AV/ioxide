namespace ioxide.file;

/// <summary>
/// The reads of one owner, one at a time, and the release of what they read with. A release waits for the read in flight:
/// the ring takes a read only at the end of the reactor's pass, and until then a closed descriptor's number, or freed
/// memory, can become somebody else's.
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
            EndRead();
            throw;
        }
    }

    void IRingCompletion.Complete(int result)
    {
        EndRead();
        _read.Complete(result);
    }

    private void EndRead()
    {
        if ((Interlocked.And(ref _state, ~Reading) & Disposed) != 0)
        {
            release();
        }
    }

    public void Dispose()
    {
        if (Interlocked.Or(ref _state, Disposed) == Idle)
        {
            release();
        }
    }
}
