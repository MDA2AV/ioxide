using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using ioxide;
using ioxide.file;

namespace Ioxide.Tests;

/// <summary>Static assets: files read off the ring by path, and 404 on a miss.</summary>
internal static class FileTests
{
    public static void Register(Runner runner)
    {
        runner.Test("file: serve a baked asset", () =>
        {
            var assets = new StaticAssets(SampleAssets());
            int port = TestServer.Start(Handlers.Files, r =>
            {
                r.AddService(assets);
                AssetReader.CreatePool(r, readers: 2, bufferBytes: 64 * 1024);
            });
            (int status, string body) = Client.Get(port, "/hello.txt");
            Assert.Equal(200, status);
            Assert.Equal("hello-asset", body);
        });

        runner.Test("file: 404 on a miss", () =>
        {
            var assets = new StaticAssets(SampleAssets());
            int port = TestServer.Start(Handlers.Files, r =>
            {
                r.AddService(assets);
                AssetReader.CreatePool(r, readers: 2, bufferBytes: 64 * 1024);
            });
            (int status, _) = Client.Get(port, "/nope.txt");
            Assert.Equal(404, status);
        });

        // The slab path drives the core TcpConnection.ReadFileAsync - read straight into the write
        // slab, no reader pool needed.
        runner.Test("file: serve via ReadFileAsync (slab path)", () =>
        {
            var assets = new StaticAssets(SampleAssets());
            int port = TestServer.Start(Handlers.FilesSlab, r => r.AddService(assets));
            (int status, string body) = Client.Get(port, "/hello.txt");
            Assert.Equal(200, status);
            Assert.Equal("hello-asset", body);
        });

        // A file larger than the base write slab forces ReadFileAsync to grow it, then the whole body
        // still leaves in one flush - guards the grow-and-read path.
        runner.Test("file: slab path grows the slab for a big file", () =>
        {
            var assets = new StaticAssets(SampleAssets());
            int port = TestServer.Start(Handlers.FilesSlab, r => r.AddService(assets));
            (int status, string body) = Client.Get(port, "/big.txt");
            Assert.Equal(200, status);
            Assert.Equal(BigAsset.Length, body.Length);
            Assert.Equal(BigAsset, body);
        });

        runner.Test("file: a reactor's stop disposes its reader pool: an idle reader is freed, a renter waiting fails with ObjectDisposedException, and a reader given back after is freed", () =>
        {
            AssetReader idle = null!, held = null!;
            Task<string> waiting = null!;

            // A reactor has one pool of a type: one reactor whose reader is idle, and one whose reader is held, with a
            // renter waiting.
            (_, Reactor quiet, Thread quietThread) = TestServer.StartConfigured(
                static conn => Task.CompletedTask,
                new ServerConfig { Tcp = new TcpOptions() },
                r =>
                {
                    AssetReader.CreatePool(r, readers: 1, bufferBytes: 4096);
                    idle = RingPool<AssetReader>.RentAsync().Result;   // idle readers are handed out at once
                    RingPool<AssetReader>.Return(idle);
                });
            (_, Reactor busy, Thread busyThread) = TestServer.StartConfigured(
                static conn => Task.CompletedTask,
                new ServerConfig { Tcp = new TcpOptions() },
                r =>
                {
                    AssetReader.CreatePool(r, readers: 1, bufferBytes: 4096);
                    held = RingPool<AssetReader>.RentAsync().Result;
                    waiting = EndOf(RingPool<AssetReader>.RentAsync);
                });

            quiet.Stop();
            busy.Stop();
            Assert.True(quietThread.Join(10_000) && busyThread.Join(10_000), "a reactor did not stop");
            string waited = waiting.Wait(5_000) ? waiting.Result : "still waiting";
            RingPool<AssetReader>.Return(held);   // from the test's thread, after the stop

            Assert.Equal("idle freed: True, waiting: ObjectDisposedException, given back after the stop freed: True",
                $"idle freed: {DisposedOf(idle) != 0}, waiting: {waited}, given back after the stop freed: {DisposedOf(held) != 0}");
        });

        runner.Test("file: once a reactor's reader pool is disposed, a rent there fails with ObjectDisposedException", () =>
        {
            RingPool<AssetReader> pool = null!;
            (_, Reactor reactor, Thread _) = TestServer.StartConfigured(
                static conn => Task.CompletedTask,
                new ServerConfig { Tcp = new TcpOptions() },
                r => pool = AssetReader.CreatePool(r, readers: 1, bufferBytes: 4096));

            string rent = "";
            Moves.On(reactor, () =>
            {
                pool.Dispose();
                Task<string> after = EndOf(RingPool<AssetReader>.RentAsync);
                rent = after.IsCompleted ? after.Result : "still waiting";
            });
            Assert.Equal("ObjectDisposedException", rent);
        });

        runner.Test("file: a refused submit frees RingFile and AssetReader for the next read", () =>
        {
            string path = Path.Combine(SampleAssets(), "hello.txt");
            var fileHost = new RefusingHost { RefusalsLeft = 1 };
            using var file = RingFile.Open(fileHost, path);
            var readerHost = new RefusingHost { RefusalsLeft = 1 };
            using var reader = new AssetReader(readerHost, 8);
            nint buffer = Marshal.AllocHGlobal(8);
            int fd = open(path, 0, 0);
            try
            {
                Assert.Throws<ObjectDisposedException>(() => file.ReadAsync(buffer, 8, 0));
                Assert.Equal(8, file.ReadAsync(buffer, 8, 0).AsTask().GetAwaiter().GetResult());
                Assert.Equal("read,read", string.Join(",", fileHost.Calls));

                Assert.Throws<ObjectDisposedException>(() => reader.ReadAsync(fd, 0));
                Assert.Equal(8, reader.ReadAsync(fd, 0).AsTask().GetAwaiter().GetResult());
                Assert.Equal("read,read", string.Join(",", readerHost.Calls));
            }
            finally
            {
                close(fd);
                Marshal.FreeHGlobal(buffer);
            }
        });

        runner.Test("file: a child process does not inherit a RingFile's descriptor", () =>
        {
            string dir = SampleAssets();
            string path = Path.Combine(dir, "hello.txt");
            string controlPath = Path.Combine(dir, "big.txt");
            RingFile? file = null;
            TestServer.Start(static conn => Task.CompletedTask, r => file = RingFile.Open(r, path));

            // The control: a file opened without close-on-exec is inherited, so a leak would be seen.
            int plain = open(controlPath, 0 /* O_RDONLY */, 0);
            string target = ExecInheritance.Target(file!.Fd);
            string control = ExecInheritance.Target(plain);
            HashSet<string> held;
            try
            {
                held = ExecInheritance.HeldByChild();
            }
            finally
            {
                close(plain);
                file.Dispose();
            }

            Assert.Equal(path, target);
            Assert.True(held.Contains(control), "control: the child did not inherit a plain file descriptor, so a leak would go unseen");
            Assert.True(!held.Contains(target), "the child inherited the RingFile's descriptor");
        });

        // An application builds its validators (ETag, Last-Modified) from the snapshot, so they must match what the file
        // system says, to the tick, and change only when a reload takes the file's new state.
        runner.Test("file: an asset carries its file's last write time, and a reload takes the new one", () =>
        {
            string dir = Directory.CreateTempSubdirectory("ioxide-mtime-").FullName;
            string path = Path.Combine(dir, "a.txt");
            File.WriteAllText(path, "asset a");

            var written = new DateTime(2024, 5, 6, 7, 8, 9, DateTimeKind.Utc).AddTicks(1_234_567);
            File.SetLastWriteTimeUtc(path, written);

            using var assets = new StaticAssets(dir);

            Assert.Equal(written, LastWriteOf(assets));
            Assert.Equal(new FileInfo(path).LastWriteTimeUtc, LastWriteOf(assets));

            File.SetLastWriteTimeUtc(path, written.AddHours(1));
            Assert.Equal(written, LastWriteOf(assets));

            assets.Reload();
            Assert.Equal(written.AddHours(1), LastWriteOf(assets));
        });
    }

    private static DateTime LastWriteOf(StaticAssets assets)
    {
        StaticAssets.Lease lease = assets.Acquire();
        try
        {
            Assert.True(lease.TryGet("/a.txt", out AssetCache.Asset asset), "the snapshot should hold /a.txt");
            return asset.LastWriteTimeUtc;
        }
        finally
        {
            lease.Dispose();
        }
    }

    private sealed class RefusingHost : IRingHost
    {
        public int RefusalsLeft;
        public List<string> Calls { get; } = [];

        public bool OnReactorThread => true;

        public void ScheduleOnReactor(Action<object?> callback, object? state) => callback(state);

        public void SubmitConnect(int fd, nint sockaddr, int sockaddrLen, IRingCompletion completion)
            => Submit("connect", completion, 0);

        public void SubmitSend(int fd, nint buffer, int length, IRingCompletion completion)
            => Submit("send", completion, length);

        public void SubmitRecv(int fd, nint buffer, int length, IRingCompletion completion)
            => Submit("recv", completion, length);

        public void SubmitRead(int fd, nint buffer, int length, long offset, IRingCompletion completion)
            => Submit("read", completion, length);

        public void SubmitWrite(int fd, nint buffer, int length, long offset, IRingCompletion completion)
            => Submit("write", completion, length);

        public void SubmitTimeout(long nanoseconds, IRingCompletion completion)
            => Submit("timeout", completion, 0);

        private void Submit(string call, IRingCompletion completion, int result)
        {
            Calls.Add(call);
            if (RefusalsLeft > 0)
            {
                RefusalsLeft--;
                throw new ObjectDisposedException(nameof(RefusingHost));
            }

            completion.Complete(result);
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_disposed")]
    private static extern ref int DisposedOf(AssetReader reader);

    // How a rent ended: the type of what it threw, or that it got a reader.
    private static async Task<string> EndOf(Func<ValueTask<AssetReader>> rent)
    {
        try
        {
            await rent();
            return "rented";
        }
        catch (Exception e)
        {
            return e.GetType().Name;
        }
    }

    [DllImport("libc")]
    private static extern int open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags, int mode);

    [DllImport("libc")]
    private static extern int close(int fd);

    // Bigger than the harness write slab (16 KiB) so serving it exercises GrowWriteSlab, but under
    // the client's 64 KiB read buffer so the whole body comes back in one shot.
    private static readonly string BigAsset = new('x', 40_000);

    private static string SampleAssets()
    {
        string dir = Path.Combine(Path.GetTempPath(), "ioxide-e2e-assets");
        Directory.CreateDirectory(dir);
        File.WriteAllText(Path.Combine(dir, "hello.txt"), "hello-asset");
        File.WriteAllText(Path.Combine(dir, "big.txt"), BigAsset);
        return dir;
    }
}
