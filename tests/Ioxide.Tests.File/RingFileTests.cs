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

    // Past the most malloc keeps on its heap (32 MiB): mapped by itself, and unmapped by its free.
    private const int MappedBytes = 64 << 20;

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

        foreach (string how in new[] { "made on the reactor", "made on another thread", "in flight as another is refused", "in flight as a second Dispose and a read follow" })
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
                        if (how == "in flight as a second Dispose and a read follow")
                        {
                            file.Dispose();
                            Assert.Throws<ObjectDisposedException>(() => file.ReadAsync(buffer, 4, 0));
                        }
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
                Assert.True(SpinWait.SpinUntil(() => ExecInheritance.Target(file.Fd) != own, 5_000), "the descriptor is still open after the read");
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

        foreach (bool stops in new[] { false, true })
        {
            runner.Test($"file: an AssetReader disposed{(stops ? " by a stopper" : "")} as a caller awaits its read still has its buffer when that caller resumes, and frees it after", () =>
            {
                using SafeFileHandle file = File.OpenHandle(Files().Own);
                Reactor reactor = Start(out _);
                var reader = new AssetReader(reactor, MappedBytes);
                Task<string> caller = null!;
                Moves.On(reactor, () =>
                {
                    caller = Read();
                    if (stops)
                    {
                        reactor.AddStopper(reader.Dispose);
                        reactor.Stop();
                    }
                    else
                    {
                        reader.Dispose();
                    }
                });
                Assert.True(caller.Wait(5_000), "the read did not end");
                Assert.True(caller.Result is "AAAA" || (stops && caller.Result is "errno 125"), caller.Result);   // a stop may cancel it
                Assert.True(SpinWait.SpinUntil(() => !IsMapped(reader.Buffer), 5_000), "the buffer was never freed");

                async Task<string> Read()
                {
                    int read = await reader.ReadAsync((int)file.DangerousGetHandle(), 0);
                    return !IsMapped(reader.Buffer) ? $"told {read}, with the buffer freed already" : read < 0 ? $"errno {-read}" : Text(reader.Buffer, read);
                }
            });
        }

        runner.Test("file: an AssetReader disposed with no read in flight frees its buffer at once", () =>
        {
            var reader = new AssetReader(Start(out _), MappedBytes);
            Assert.True(IsMapped(reader.Buffer), "the buffer is not mapped by itself, so the test shows nothing");
            reader.Dispose();
            Assert.True(!IsMapped(reader.Buffer), "the buffer is still there");
        });
    }

    // msync refuses what is not mapped (ENOMEM), where a look at it would end the process.
    private static bool IsMapped(nint memory) => msync(memory & ~0xFFF, 4096, 1 /* MS_ASYNC */) == 0;

    [DllImport("libc", SetLastError = true)]
    private static extern int msync(nint address, nint length, int flags);

    private static unsafe string Text(nint memory, int bytes) => Encoding.ASCII.GetString((byte*)memory, bytes);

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
        string held = Text(memory, bytes);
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
