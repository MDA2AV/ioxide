using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;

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

        runner.Test("ring pool: renters whose reactor has stopped pass the item down the line, to the first renter on a running reactor, which gets it there", () =>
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

            Task<object> waiting = null!;
            Exception? fault = null;
            using var rented = new ManualResetEventSlim();
            using var returned = new ManualResetEventSlim();

            // OnStart stands in for a handler: it runs on the reactor's thread, and is where a test can end a reactor by a
            // fault. The rent waits there, the item is returned to it, and the reactor faults before its loop could run the
            // switch the return posted: its teardown sends that switch to the thread pool, where it fails.
            var reactor = new Reactor(0, new ServerConfig { ReactorCount = 1, Tcp = null, Udp = null, RecvBufferSize = 4096, RecvSlots = 64 })
            {
                OnStart = _ =>
                {
                    waiting = pool.RentAsync().AsTask();
                    rented.Set();
                    Assert.True(returned.Wait(10_000), "the item was never returned");
                    throw new InvalidOperationException("fault-on-purpose");
                },
                OnFault = (_, e) => fault = e,
            };
            var thread = new Thread(reactor.Run) { IsBackground = true, Name = "ring-pool-faulting-reactor" };
            thread.Start();

            Assert.True(rented.Wait(10_000), "the reactor never rented");
            Assert.True(!waiting.IsCompleted, "the rent on the reactor did not wait for the item");
            pool.Return(held);   // the renter's continuation, here, posts its switch to the reactor, still open
            returned.Set();
            Assert.True(thread.Join(10_000), "the reactor did not end");
            Assert.True(fault is InvalidOperationException { Message: "fault-on-purpose" }, $"the reactor ended otherwise: {fault}");
            Assert.True(SpinWait.SpinUntil(() => waiting.IsCompleted, 5_000), "the renter on the faulted reactor was never told");

            Task<object> next = pool.RentAsync().AsTask();
            Assert.True(next.Wait(2_000),
                $"the item went with the renter whose reactor faulted ({waiting.Status}, {waiting.Exception?.InnerException?.GetType().Name}): the pool has none left");
            AssertStopped(waiting, "the renter on the faulted reactor");
        });
    }

    // A rent that fails as the switch to a stopped reactor does: it sees the ObjectDisposedException it always did.
    private static void AssertStopped<T>(Task<T> rent, string who)
        => Assert.True(rent.Exception?.InnerException is ObjectDisposedException,
            $"{who} ended {rent.Status} ({rent.Exception?.InnerException?.GetType().Name}), not with its switch's ObjectDisposedException");

    private static Queue<TaskCompletionSource<object>> WaitersOf(RingPool<object> pool) => PoolOf<object>.Waiters(pool);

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
