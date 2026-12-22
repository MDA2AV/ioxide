using static ioxide.Native;

namespace ioxide.file;

/// <summary>
/// A file whose reads run on the host's ring: opened once (blocking), then each read is an
/// IORING_OP_READ at an offset, resumed inline. One read in flight at a time; for per-reactor
/// concurrency over a directory, pool <see cref="AssetReader"/>s over an <see cref="AssetCache"/>.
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

    /// <summary>Closes the file, once the read in flight has ended if there is one. Safe from any thread.</summary>
    public void Dispose() => _reads.Dispose();
}
