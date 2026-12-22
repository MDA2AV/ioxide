using System.Runtime.InteropServices;
using System.Text;
using ioxide;
using ioxide.file;
using Microsoft.Win32.SafeHandles;

namespace Ioxide.Tests;

/// <summary>
/// A read and the Dispose of what it reads with. A closed descriptor's number goes to the next open and freed memory to
/// the next allocation, and the ring takes a read only at the end of the reactor's pass.
/// </summary>
internal static class RingFileTests
{
    private const int ReaderBytes = 256;

    public static void Register(Runner runner)
    {
        runner.Test("file: a read on a RingFile after Dispose is refused, not made on whatever opened its descriptor's number next", () =>
        {
            (string own, string other) = Files();
            RingFile file = RingFile.Open(Start(out _), own);
            file.Dispose();

            using var opened = new Opened(other, file.Fd);
            if (!opened.TookNumber)
            {
                throw new SkipException("no other open took the descriptor's number");
            }
            Assert.Equal(nameof(ObjectDisposedException), End(buffer => file.ReadAsync(buffer, 4, 0)));

            file.Dispose();
            Assert.Equal(other, ExecInheritance.Target(file.Fd));   // a second Dispose closes nothing
        });

        foreach (string how in new[] { "made on the reactor", "made on another thread", "in flight as another is refused" })
        {
            runner.Test($"file: a read {how} just ahead of Dispose reads its own file, whose descriptor closes once it ends", () =>
            {
                (string own, string other) = Files();
                Reactor reactor = Start(out _);
                RingFile file = RingFile.Open(reactor, own);
                Opened opened = null!;

                string got = End(buffer =>
                {
                    Task<int> read = null!;
                    void ReadAndDispose()
                    {
                        read = file.ReadAsync(buffer, 4, 0).AsTask();
                        if (how == "in flight as another is refused")
                        {
                            Assert.Throws<InvalidOperationException>(() => file.ReadAsync(buffer, 4, 0));
                        }
                        file.Dispose();
                        opened = new Opened(other, file.Fd);
                    }

                    if (how == "made on another thread")
                    {
                        using Moves.Held held = Moves.Hold(reactor);
                        ReadAndDispose();
                    }
                    else
                    {
                        Moves.On(reactor, ReadAndDispose);
                    }
                    return new ValueTask<int>(read);
                });
                opened.Dispose();

                Assert.Equal("AAAA", got);
                Assert.True(ExecInheritance.Target(file.Fd) != own, "the descriptor is still open after the read");
            });
        }

        runner.Test("file: reads on a RingFile follow one another, and one refused by a stopped reactor does not keep the descriptor open", () =>
        {
            (string own, _) = Files();
            Reactor reactor = Start(out Thread thread);
            RingFile file = RingFile.Open(reactor, own);
            async ValueTask<int> OneByOne(nint buffer)
            {
                int read = 0;
                while (read < 4)
                {
                    read += await file.ReadAsync(buffer + read, 1, read);
                }
                return read + await file.ReadAsync(buffer, 4, read);   // at the end of the file, 0
            }
            Assert.Equal("AAAA", End(OneByOne));

            reactor.Stop();
            Assert.True(thread.Join(10_000), "the reactor did not stop");
            Assert.Equal(nameof(ObjectDisposedException), End(buffer => file.ReadAsync(buffer, 4, 0)));
            file.Dispose();
            Assert.True(ExecInheritance.Target(file.Fd) != own, "the descriptor is still open");
        });

        runner.Test("file: a read on an AssetReader after Dispose is refused, not made into the memory it freed", () =>
        {
            using SafeFileHandle file = File.OpenHandle(Files().Own);
            var reader = new AssetReader(Start(out _), ReaderBytes);
            reader.Dispose();

            Assert.Equal(nameof(ObjectDisposedException), End(_ => reader.ReadAsync((int)file.DangerousGetHandle(), 0)));
        });

        runner.Test("file: an AssetReader disposed with a read in flight keeps its memory until the read ends", () =>
        {
            using SafeFileHandle file = File.OpenHandle(Files().Own);
            Reactor reactor = Start(out _);
            var reader = new AssetReader(reactor, ReaderBytes);

            // What the thread that freed allocates next: the allocator hands it the freed memory first.
            var next = new nint[8];
            Task<int> read = null!;
            Moves.On(reactor, () =>
            {
                Free(Allocate(ReaderBytes, 'z'), 0);   // both compiled by now, or the JIT would allocate in between
                read = reader.ReadAsync((int)file.DangerousGetHandle(), 0).AsTask();
                reader.Dispose();
                for (int i = 0; i < next.Length; i++)
                {
                    next[i] = Allocate(ReaderBytes, 'z');
                }
            });

            Assert.True(read.Wait(5_000), "the read did not end");
            Assert.Equal(4, read.Result);
            Assert.Equal("zzzz zzzz zzzz zzzz zzzz zzzz zzzz zzzz", string.Join(" ", next.Select(memory => Free(memory, 4))));
        });
    }

    /// <summary>How a read of four bytes ended: what it read, its errno, or the type of what it threw.</summary>
    private static string End(Func<nint, ValueTask<int>> read)
    {
        nint buffer = Allocate(4, '-');
        Task<int> reading;
        try
        {
            reading = read(buffer).AsTask();
        }
        catch (Exception e)
        {
            Free(buffer, 0);
            return e.GetType().Name;
        }

        Assert.True(reading.Wait(5_000), "the read did not end");   // which leaves it its buffer
        string got = Free(buffer, 4);
        return reading.Result < 0 ? $"errno {-reading.Result}" : got[..reading.Result];
    }

    private static unsafe nint Allocate(int bytes, char fill)
    {
        void* memory = NativeMemory.Alloc((nuint)bytes);
        new Span<byte>(memory, bytes).Fill((byte)fill);
        return (nint)memory;
    }

    /// <summary>Frees it, and returns its first bytes.</summary>
    private static unsafe string Free(nint memory, int bytes)
    {
        string held = Encoding.ASCII.GetString((byte*)memory, bytes);
        NativeMemory.Free((void*)memory);
        return held;
    }

    /// <summary>A file opened again and again, until it is given the number asked for or it is clear that it won't be.</summary>
    private sealed class Opened : IDisposable
    {
        private readonly List<SafeFileHandle> _files = [];

        public bool TookNumber { get; }

        public Opened(string path, int number)
        {
            while (!TookNumber && _files.Count < 32)
            {
                _files.Add(File.OpenHandle(path));
                TookNumber = (int)_files[^1].DangerousGetHandle() == number;
            }
        }

        public void Dispose() => _files.ForEach(static file => file.Dispose());
    }

    private static Reactor Start(out Thread thread)
    {
        (_, Reactor reactor, thread) = TestServer.StartConfigured(static _ => Task.CompletedTask, new ServerConfig { Tcp = new TcpOptions() });
        return reactor;
    }

    private static (string Own, string Other) Files()
    {
        string dir = Directory.CreateTempSubdirectory("ioxide-ring-file-").FullName;
        string own = Path.Combine(dir, "own"), other = Path.Combine(dir, "other");
        File.WriteAllText(own, "AAAA");
        File.WriteAllText(other, "BBBB");
        return (own, other);
    }
}
