using static ioxide.Native;

namespace ioxide.file;

/// <summary>
/// A file whose reads run on the host's ring: opened once (blocking), then each read is an
/// IORING_OP_READ at an offset, resumed inline. One read at a time, awaited before the next is made: it isn't
/// safe to share concurrently. For per-reactor concurrency over a directory, pool
/// <see cref="AssetReader"/>s over an <see cref="AssetCache"/>.
/// </summary>
public sealed class RingFile : IDisposable
{
    private readonly RingRead _reads;

    public int Fd { get; }

    public long Length { get; }

    private RingFile(IRingHost host, int fd, long length)
    {
        Fd = fd;
        Length = length;
        _reads = new RingRead(this, host, () => close(fd));
    }

    /// <summary>Open <paramref name="path"/> read-only. Blocking open, one-time.</summary>
    public static RingFile Open(IRingHost host, string path)
    {
        int fd = open(path, O_RDONLY | O_CLOEXEC, 0);

        if (fd < 0)
        {
            throw new InvalidOperationException($"Could not open '{path}'.");
        }

        return new RingFile(host, fd, FileLength(fd));
    }

    /// <summary>
    /// Read up to <paramref name="length"/> bytes into native memory at
    /// <paramref name="destination"/>, starting at <paramref name="offset"/> in the file. The
    /// result is the number of bytes read (0 at end of file) or a negative errno.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The file was disposed, or the host stopped.</exception>
    public ValueTask<int> ReadAsync(nint destination, int length, long offset) => _reads.ReadAsync(Fd, destination, length, offset);

    /// <summary>
    /// Closes the file, or leaves that to the end of the read in flight. Safe from any thread. A reactor that failed ends no
    /// read: one it had in flight keeps the file open.
    /// </summary>
    public void Dispose() => _reads.Dispose();
}
