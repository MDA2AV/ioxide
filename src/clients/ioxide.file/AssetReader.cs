using System.Runtime.InteropServices;

namespace ioxide.file;

/// <summary>
/// One unit of file-serving capacity: an op source plus a native read buffer, reading any
/// descriptor (typically <see cref="AssetCache"/> fds) at an offset, resumed inline. Pooled per
/// reactor via <see cref="CreatePool"/> so concurrent requests don't serialize.
/// </summary>
public sealed unsafe class AssetReader : IDisposable
{
    private readonly RingRead _reads;

    /// <summary>The reader's native buffer; valid until the reader is returned to its pool.</summary>
    public nint Buffer { get; }

    public int Capacity { get; }

    public AssetReader(IRingHost host, int bufferBytes)
    {
        Buffer = (nint)NativeMemory.Alloc((nuint)bufferBytes);
        Capacity = bufferBytes;
        _reads = new RingRead(this, host, () => NativeMemory.Free((void*)Buffer));
    }

    /// <summary>
    /// Read up to <see cref="Capacity"/> bytes of <paramref name="fd"/> from
    /// <paramref name="offset"/> into <see cref="Buffer"/>; returns bytes read or a negative errno.
    /// One call never returns more than <see cref="Capacity"/> bytes - to serve a file larger than
    /// the buffer, call repeatedly at advancing offsets (<c>offset += bytesRead</c>) until done.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The reader was disposed, or the host stopped.</exception>
    public ValueTask<int> ReadAsync(int fd, long offset) => _reads.ReadAsync(fd, Buffer, Capacity, offset);

    /// <summary>
    /// Build a per-reactor reader pool, which handlers rent from with <c>RingPool&lt;AssetReader&gt;.RentAsync()</c> (the
    /// readers of the reactor the rent runs on), and register it as a service. <paramref name="readers"/> bounds
    /// concurrent reads; size <paramref name="bufferBytes"/> for the largest asset. The reactor's stop
    /// disposes the pool, and with it each reader once it is back.
    /// </summary>
    public static RingPool<AssetReader> CreatePool(Reactor reactor, int readers, int bufferBytes)
    {
        var pool = new RingPool<AssetReader>(reactor);
        for (int i = 0; i < readers; i++)
        {
            pool.Add(new AssetReader(reactor, bufferBytes));
        }

        reactor.AddService(pool);
        reactor.AddStopper(pool.Dispose);
        return pool;
    }

    /// <summary>
    /// Frees <see cref="Buffer"/>, or leaves that to the end of the read in flight, once its caller has been resumed. Safe
    /// from any thread that knows nobody uses the buffer any more. A reactor that failed ends no read: one it had in flight
    /// keeps the buffer.
    /// </summary>
    public void Dispose() => _reads.Dispose();
}
