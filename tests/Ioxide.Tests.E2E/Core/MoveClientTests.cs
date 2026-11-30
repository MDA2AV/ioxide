using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.file;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="RingPool{T}"/>, the building block of the per-reactor client pools, as a handler meets it when its connection
/// changes reactors (<see cref="TcpOptions.Rebalance"/>). A handler that keeps the pool of the reactor its connection was
/// accepted on, rather than taking it from <see cref="Reactor.Current"/> after each read, rents from it on whichever
/// reactor its connection is on by then; and a renter whose own reactor ends while it waits leaves the item to the pool.
/// </summary>
internal static class MoveClientTests
{
    public static void Register(Runner runner)
    {
        runner.Test("ring pool under moves: a handler keeping the pool of the reactor it was accepted on rents from it after a move, and when it has to wait, a return on that reactor sends it on on the one its connection is on", () =>
        {
            var pool = new RingPool<object>();
            pool.Return(new object());
            using var fleet = new MoveFleet(2, conn => RentAndTell(conn, pool));
            (Socket client, TcpConnection conn) = fleet.Connect();

            Assert.Equal("read on 0, rented and back on 0", MoveFleet.Receive(Send(client, "one"), "read on 0, rented and back on 0".Length + 1).TrimEnd('\n'));
            Moves.To(conn, fleet.B);

            object held = null!;
            Moves.On(fleet.A, () => held = pool.RentAsync().Result);   // the only item, so the handler's rent waits
            client.Send("two"u8);
            Assert.True(SpinWait.SpinUntil(() => WaitersOf(pool).Count == 1, 5_000), "the handler never waited for an item");
            Moves.On(fleet.A, () => pool.Return(held));   // returned on A, whose thread runs the renter's continuation
            Assert.Equal("read on 1, rented and back on 1", MoveFleet.Receive(client, "read on 1, rented and back on 1".Length + 1).TrimEnd('\n'));
        });

        runner.Test("ring pool under moves: Handlers.Files, its connection moved to B, rents B's readers, so with A's only reader held its request is still served", () =>
        {
            var assets = new StaticAssets(AssetsDir());
            var readers = new RingPool<AssetReader>[2];
            using var fleet = new MoveFleet(2, conn => Handlers.Files(conn.Reactor, conn), onStart: (i, r) =>
            {
                r.AddService(assets);
                readers[i] = AssetReader.CreatePool(r, readers: 1, bufferBytes: 64 * 1024);
            });
            (Socket client, TcpConnection conn) = fleet.Connect();
            client.ReceiveTimeout = 4_000;
            using var stream = new NetworkStream(client, ownsSocket: false);

            Client.Send(stream, "/hello.txt");
            Assert.Equal(200, Client.ReadResponse(stream).Status);
            Moves.To(conn, fleet.B);

            AssetReader heldOnA = null!;
            Moves.On(fleet.A, () => heldOnA = readers[0].RentAsync().Result);   // A's only reader: a rent from A's pool waits
            try
            {
                Client.Send(stream, "/hello.txt");
                (int Status, string Body) response;
                try
                {
                    response = Client.ReadResponse(stream);
                }
                catch (IOException)
                {
                    throw new Exception($"no answer in 4 s: the handler, its connection on B, {(WaitersOf(readers[0]).Count == 1 ? "waits for A's reader" : "never answered")}");
                }
                Assert.Equal(200, response.Status);
                Assert.Equal("hello-asset", response.Body);
            }
            finally
            {
                Moves.On(fleet.A, () => readers[0].Return(heldOnA));
            }
        });

        runner.Test("ring pool: a renter waiting on another reactor's pool, whose own reactor stops before an item comes back, leaves the item to the pool", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell);
            var pool = new RingPool<object>();
            pool.Return(new object());

            object held = null!;
            Moves.On(fleet.A, () => held = pool.RentAsync().Result);   // A's handlers hold the only item
            Task<object> waiting = null!;
            Moves.On(fleet.B, () => waiting = pool.RentAsync().AsTask());   // as a handler moved to B rents from A's pool

            fleet.B.Stop();
            Assert.True(fleet.Threads[1].Join(5_000), "B did not stop");
            Moves.On(fleet.A, () => pool.Return(held));
            Assert.True(SpinWait.SpinUntil(() => waiting.IsCompleted, 5_000), "the renter on the stopped reactor was never told");

            Task<object> next = null!;
            Moves.On(fleet.A, () => next = pool.RentAsync().AsTask());
            Assert.True(next.Wait(2_000),
                $"the item went with the renter whose reactor stopped ({waiting.Status}, {waiting.Exception?.InnerException?.GetType().Name}): the pool has none left");
            AssertStopped(waiting, "the renter on the stopped reactor");
        });

        runner.Test("ring pool: renters whose reactor has stopped pass the item down the line, to the first renter on a running reactor, which gets it there, and it alone", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell);
            var pool = new RingPool<object>();
            var only = new object();
            pool.Return(only);

            object held = null!;
            Moves.On(fleet.A, () => held = pool.RentAsync().Result);
            var onB = new Task<object>[2];
            Moves.On(fleet.B, () =>
            {
                onB[0] = pool.RentAsync().AsTask();
                onB[1] = pool.RentAsync().AsTask();
            });
            Task<(object Item, int ResumedOn)> onA = null!;
            Moves.On(fleet.A, () => onA = RentAndSayWhere(pool));   // in line behind the two on B

            fleet.B.Stop();
            Assert.True(fleet.Threads[1].Join(5_000), "B did not stop");
            Moves.On(fleet.A, () => pool.Return(held));

            Assert.True(onA.Wait(5_000),
                $"the renter on A, in line behind two on the stopped B, never got the item (B's: {onB[0].Status}, {onB[1].Status})");
            Assert.True(ReferenceEquals(only, onA.Result.Item), "the renter on A got something other than the pool's only item");
            Assert.Equal(0, onA.Result.ResumedOn);
            AssertStopped(onB[0], "the first renter on the stopped reactor");
            AssertStopped(onB[1], "the second renter on the stopped reactor");

            // Everyone in the line is done, and A's renter has the only item: a rent now waits, or the item went out twice.
            Task<object> after = null!;
            Moves.On(fleet.A, () => after = pool.RentAsync().AsTask());
            Assert.True(!after.Wait(100), "a rent made while A's renter holds the pool's only item got one: the item was handed out twice");
        });

        runner.Test("ring pool: an item a renter on a stopped reactor leaves to a pool disposed meanwhile is disposed with it", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell);
            var pool = new RingPool<Resource>();
            var only = new Resource();
            pool.Return(only);

            Resource held = null!;
            Moves.On(fleet.A, () => held = pool.RentAsync().Result);
            Task<Resource> waiting = null!;
            Moves.On(fleet.B, () => waiting = pool.RentAsync().AsTask());

            fleet.B.Stop();
            Assert.True(fleet.Threads[1].Join(5_000), "B did not stop");
            Moves.On(fleet.A, () =>
            {
                pool.Return(held);   // to the renter on B, whose switch goes on from the thread pool...
                pool.Dispose();      // ...where it fails before or after this: either way the item ends here
            });

            Assert.True(SpinWait.SpinUntil(() => only.Disposed, 5_000),
                $"the item was neither disposed with the pool nor kept: it went with the renter whose reactor stopped ({waiting.Status})");
            AssertStopped(waiting, "the renter on the stopped reactor");
        });

        runner.Test("ring pool: a renter whose reactor faults with the item already on its way to it leaves the item to the pool", () =>
        {
            var pool = new RingPool<object>();
            pool.Return(new object());
            object held = pool.RentAsync().Result;   // on no reactor: the only item, at once

            // Returned here, on the test's thread, the item reaches the renter's continuation, which posts its switch to
            // the reactor while it still takes posts; the reactor then faults before running it.
            Task<object> waiting = RentOnReactorThatFaults(pool, meanwhile: () => pool.Return(held));
            Assert.True(SpinWait.SpinUntil(() => waiting.IsCompleted, 5_000), "the renter on the faulted reactor was never told");

            Task<object> next = pool.RentAsync().AsTask();
            Assert.True(next.Wait(2_000),
                $"the item went with the renter whose reactor faulted ({waiting.Status}, {waiting.Exception?.InnerException?.GetType().Name}): the pool has none left");
            AssertStopped(waiting, "the renter on the faulted reactor");
        });

        runner.Test("ring pool: a renter whose reactor ends, its item left to a pool disposed meanwhile whose Dispose of it throws, still fails with ObjectDisposedException", () =>
        {
            var pool = new RingPool<ThrowsOnDispose>();
            var only = new ThrowsOnDispose();
            pool.Return(only);
            ThrowsOnDispose held = pool.RentAsync().Result;

            // The item goes to the renter, then the pool is disposed, both while the renter's reactor still takes posts: the
            // give-back after the reactor faults is sure to find the pool disposed, and disposes the item.
            Task<ThrowsOnDispose> waiting = RentOnReactorThatFaults(pool, meanwhile: () =>
            {
                pool.Return(held);
                pool.Dispose();
            });

            Assert.True(SpinWait.SpinUntil(() => only.DisposeCalled, 5_000),
                $"the item was never disposed: it went with the renter whose reactor faulted ({waiting.Status})");
            AssertStopped(waiting, "the renter whose item's Dispose threw");
        });

        runner.Test("ring pool: a renter on another reactor, waiting on a pool whose own reactor stops and disposes it, fails with ObjectDisposedException holding nothing, and the item handed back after is disposed", () =>
        {
            var pool = new RingPool<Resource>();
            var only = new Resource();
            pool.Return(only);
            using var fleet = new MoveFleet(2, MoveFleet.Tell, onStart: (i, r) =>
            {
                if (i == 0)
                {
                    r.AddStopper(pool.Dispose);   // as AssetReader.CreatePool does for the pool it starts on a reactor
                }
            });

            Resource held = null!;
            Moves.On(fleet.A, () => held = pool.RentAsync().Result);   // a handler on A has the only item
            Task<Resource> waiting = null!;
            Moves.On(fleet.B, () => waiting = pool.RentAsync().AsTask());

            fleet.A.Stop();
            Assert.True(fleet.Threads[0].Join(5_000), "A did not stop");
            AssertStopped(waiting, "the renter on B");
            Assert.True(!only.Disposed, "the stop disposed the item a handler still held");

            pool.Return(held);   // the handler lets go after its reactor's stop
            Assert.True(only.Disposed, "the item handed back to the pool its reactor's stop disposed was kept");
        });
    }

    // A rent the give-back runs before failing, so what it sets off, the next renter or a disposal, can be seen first: the
    // rent is waited for before it is looked at.
    private static void AssertStopped<T>(Task<T> rent, string who)
    {
        Assert.True(SpinWait.SpinUntil(() => rent.IsCompleted, 5_000), $"{who} never ended");
        Assert.True(rent.Exception?.InnerException is ObjectDisposedException,
            $"{who} ended {rent.Status} ({rent.Exception?.InnerException?.GetType().Name}), not with ObjectDisposedException");
    }

    // OnStart stands in for a handler: it runs on the reactor's thread, and is where a test can end a reactor by a fault.
    // The rent is made there and waits; meanwhile runs on the test's thread while the reactor still takes posts; then the
    // reactor faults, and its teardown sends what was posted to it to the thread pool, where a switch to it fails.
    private static Task<T> RentOnReactorThatFaults<T>(RingPool<T> pool, Action meanwhile) where T : class
    {
        Task<T> waiting = null!;
        Exception? fault = null;
        using var rented = new ManualResetEventSlim();
        using var go = new ManualResetEventSlim();

        var reactor = new Reactor(0, new ServerConfig { ReactorCount = 1, Tcp = null, Udp = null, RecvBufferSize = 4096, RecvSlots = 64 })
        {
            OnStart = _ =>
            {
                waiting = pool.RentAsync().AsTask();
                rented.Set();
                Assert.True(go.Wait(10_000), "the test never let the reactor go on");
                throw new InvalidOperationException("fault-on-purpose");
            },
            OnFault = (_, e) => fault = e,
        };
        var thread = new Thread(reactor.Run) { IsBackground = true, Name = "ring-pool-faulting-reactor" };
        thread.Start();

        Assert.True(rented.Wait(10_000), "the reactor never rented");
        try
        {
            Assert.True(!waiting.IsCompleted, "the rent on the reactor did not wait for the item");
            meanwhile();
        }
        finally
        {
            go.Set();
        }
        Assert.True(thread.Join(10_000), "the reactor did not end");
        Assert.True(fault is InvalidOperationException { Message: "fault-on-purpose" }, $"the reactor ended otherwise: {fault}");
        return waiting;
    }

    private static Queue<TaskCompletionSource<T>> WaitersOf<T>(RingPool<T> pool) where T : class => PoolOf<T>.Waiters(pool);

    private static class PoolOf<T> where T : class
    {
        [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_waiters")]
        public static extern ref Queue<TaskCompletionSource<T>> Waiters(RingPool<T> pool);
    }

    private sealed class Resource : IDisposable
    {
        private volatile bool _disposed;

        public bool Disposed => _disposed;

        public void Dispose() => _disposed = true;
    }

    private sealed class ThrowsOnDispose : IDisposable
    {
        private volatile bool _disposeCalled;

        public bool DisposeCalled => _disposeCalled;

        public void Dispose()
        {
            _disposeCalled = true;
            throw new InvalidOperationException("dispose-threw-on-purpose");
        }
    }

    // A file to serve, in a directory of this suite's own.
    private static string AssetsDir()
    {
        string dir = Path.Combine(Path.GetTempPath(), "ioxide-move-assets");
        Directory.CreateDirectory(dir);
        File.WriteAllText(Path.Combine(dir, "hello.txt"), "hello-asset");
        return dir;
    }

    private static Socket Send(Socket client, string message)
    {
        client.Send(Encoding.ASCII.GetBytes(message));
        return client;
    }

    // Rents, and says which reactor the rent resumed on.
    private static async Task<(object Item, int ResumedOn)> RentAndSayWhere(RingPool<object> pool)
    {
        object item = await pool.RentAsync();
        return (item, Reactor.Current?.ShardIndex ?? -1);
    }

    // Rents from the pool it was given, notes where the rent resumed, returns, and answers.
    private static async Task RentAndTell(TcpConnection conn, RingPool<object> pool)
    {
        try
        {
            for (string got; (got = await MoveFleet.ReadText(conn)).Length > 0;)
            {
                int read = Reactor.Current!.ShardIndex;
                object item = await pool.RentAsync();
                string resumed = Reactor.Current?.ShardIndex.ToString() ?? "-";
                pool.Return(item);
                conn.Write(Encoding.ASCII.GetBytes($"read on {read}, rented and back on {resumed}\n"));
                await conn.FlushAsync();
            }
        }
        finally
        {
            conn.DecRef();
        }
    }
}
