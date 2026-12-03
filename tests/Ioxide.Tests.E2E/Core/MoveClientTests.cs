using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.file;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="RingPool{T}"/>, the building block of the per-reactor client pools, as a handler meets it when its connection
/// changes reactors (<see cref="TcpOptions.Rebalance"/>). A reactor has one pool of a type, and a handler holds none:
/// <see cref="RingPool{T}.RentAsync"/> rents from the pool of the reactor the calling thread runs, so after a move it rents
/// from the reactor the connection is on now. <see cref="RingPool{T}.Return"/> sends a resource back to the pool it came
/// from, from any thread.
/// </summary>
internal static class MoveClientTests
{
    public static void Register(Runner runner)
    {
        runner.Test("ring pool: a rent takes the pool of the reactor the calling thread runs, and throws on a thread that runs none", () =>
        {
            var pools = new RingPool<Tag>[2];
            using var fleet = new MoveFleet(2, static conn => { conn.DecRef(); return Task.CompletedTask; }, onStart: (i, r) =>
            {
                pools[i] = new RingPool<Tag>(r);
                pools[i].Add(new Tag(i == 0 ? "a" : "b"));
            });

            Assert.Equal("a", RentOn(fleet.A));
            Assert.Equal("b", RentOn(fleet.B));
            Assert.Throws<InvalidOperationException>(() => RingPool<Tag>.RentAsync(), "on a thread that runs no reactor");
            AssertOwnItems(fleet, pools, "the rents on each reactor and their returns");
        });

        runner.Test("ring pool: a reactor has one pool of a type - a second one throws while the first is not disposed, and once it is, the new one is the reactor's", () =>
        {
            using var fleet = new MoveFleet(1, static conn => { conn.DecRef(); return Task.CompletedTask; });
            var first = new RingPool<Tag>(fleet.A);   // made on the test's thread: a pool can be made on any
            first.Add(new Tag("first"));
            Assert.Equal("first", RentOn(fleet.A));

            Assert.Throws<InvalidOperationException>(() => new RingPool<Tag>(fleet.A), "has a RingPool<Tag> already");

            first.Dispose();
            var second = new RingPool<Tag>(fleet.A);
            second.Add(new Tag("second"));
            Assert.Equal("second", RentOn(fleet.A));
        });

        runner.Test("ring pool: a resource belongs to the pool it was added to - adding it to another throws, and so does returning one no pool was given", () =>
        {
            var pools = new RingPool<Tag>[2];
            using var fleet = new MoveFleet(2, static conn => { conn.DecRef(); return Task.CompletedTask; },
                onStart: (i, r) => pools[i] = new RingPool<Tag>(r));

            var tag = new Tag("a");
            pools[0].Add(tag);
            Assert.Throws<InvalidOperationException>(() => pools[1].Add(tag), "is a RingPool's already");
            Assert.Throws<InvalidOperationException>(() => RingPool<Tag>.Return(new Tag("stray")), "is no RingPool's");
        });

        runner.Test("ring pool under moves: a handler's rent after its connection moved takes the pool of the reactor it is on, and the item goes back there, returned on another reactor's thread or on a thread that runs no reactor", () =>
        {
            var pools = new RingPool<Tag>[2];
            using var fleet = new MoveFleet(2, RentAndTell, onStart: (i, r) =>
            {
                pools[i] = new RingPool<Tag>(r);
                pools[i].Add(new Tag(i == 0 ? "a" : "b"));
            });
            (Socket client, TcpConnection conn) = fleet.Connect();

            Assert.Equal("read on 0, rented a on 0", Ask(client, "one", "read on 0, rented a on 0"));
            Moves.To(conn, fleet.B);
            Assert.Equal("read on 1, rented b on 1", Ask(client, "two", "read on 1, rented b on 1"));
            AssertOwnItems(fleet, pools, "the handler on B returned its item");

            Tag held = HoldOn(fleet.B);
            Moves.On(fleet.A, () => RingPool<Tag>.Return(held));   // B's item, returned on A's thread
            AssertOwnItems(fleet, pools, "B's item was returned on A's thread");

            held = HoldOn(fleet.B);
            RingPool<Tag>.Return(held);   // from the test's thread, which runs no reactor
            AssertOwnItems(fleet, pools, "B's item was returned from a thread that runs no reactor");
        });

        runner.Test("ring pool under moves: on a reactor with no pool of the type, a rent throws, as a rent never takes another reactor's, and the other reactor's pool keeps its item", () =>
        {
            RingPool<Tag> pool = null!;
            using var fleet = new MoveFleet(2, RentAndTell, onStart: (i, r) =>
            {
                if (i == 0)
                {
                    pool = new RingPool<Tag>(r);
                    pool.Add(new Tag("a"));
                }
            });
            (Socket client, TcpConnection conn) = fleet.Connect();

            Assert.Equal("read on 0, rented a on 0", Ask(client, "one", "read on 0, rented a on 0"));
            Moves.To(conn, fleet.B);
            Assert.Equal("read on 1, refused: InvalidOperationException", Ask(client, "two", "read on 1, refused: InvalidOperationException"));

            string idle = "";
            Moves.On(fleet.A, () => idle = string.Join(",", IdleOf(pool)));
            Assert.Equal("a", idle);
        });

        runner.Test("ring pool: an item handed to a thread that runs no reactor and returned there goes on to the handler waiting on its pool's reactor, which goes on there", () =>
        {
            RingPool<Tag> pool = null!;
            using var fleet = new MoveFleet(2, RentAndTell, onStart: (i, r) =>
            {
                if (i == 0)
                {
                    pool = new RingPool<Tag>(r);
                    pool.Add(new Tag("a"));
                }
            });
            (Socket client, TcpConnection _) = fleet.Connect();

            Tag held = HoldOn(fleet.A);   // rented on A, handed to the test's thread
            client.Send("one"u8);
            Assert.True(SpinWait.SpinUntil(() => WaitersOf(pool).Count == 1, 5_000), "the handler never waited for an item");
            RingPool<Tag>.Return(held);   // from the test's thread: the handler goes on on A, where it rented
            Assert.Equal("read on 0, rented a on 0", MoveFleet.Receive(client, "read on 0, rented a on 0".Length + 1).TrimEnd('\n'));
        });

        runner.Test("ring pool under moves: Handlers.Files, its connection moved to B, rents B's readers, so with A's only reader held its request is still served", () =>
        {
            var assets = new StaticAssets(AssetsDir());
            var readers = new RingPool<AssetReader>[2];
            using var fleet = new MoveFleet(2, conn => Handlers.Files(conn), onStart: (i, r) =>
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
            Moves.On(fleet.A, () => heldOnA = RingPool<AssetReader>.RentAsync().Result);   // A's only reader: a rent on A waits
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
                RingPool<AssetReader>.Return(heldOnA);
            }
        });

        runner.Test("ring pool: a renter whose reactor stops while its item is on the way gives the item back, so the pool, disposed with the reactor, disposes it, and the renter fails with ObjectDisposedException", () =>
        {
            var only = new Disposable();
            Disposable held = null!;
            Task<Disposable> waiting = null!;
            using var rented = new ManualResetEventSlim();
            using var fail = new ManualResetEventSlim();

            // The start rents the only item, waits for it again, then fails: the reactor stops with the waiter's way back
            // to it queued.
            var reactor = new Reactor(0, Bare())
            {
                OnStart = r =>
                {
                    var pool = new RingPool<Disposable>(r);
                    r.AddStopper(pool.Dispose);   // as AssetReader.CreatePool does
                    pool.Add(only);
                    held = RingPool<Disposable>.RentAsync().Result;
                    waiting = RingPool<Disposable>.RentAsync().AsTask();
                    rented.Set();
                    fail.Wait(10_000);
                    throw new InvalidOperationException("the start fails on purpose");
                },
                OnFault = static (_, _) => { },
            };
            var thread = new Thread(reactor.Run) { IsBackground = true, Name = "ring-pool-stopping" };
            thread.Start();
            Assert.True(rented.Wait(10_000), "the reactor never rented");

            RingPool<Disposable>.Return(held);   // to the waiter, whose way back to the reactor is queued there
            fail.Set();
            Assert.True(thread.Join(10_000), "the reactor did not stop");
            Assert.True(SpinWait.SpinUntil(() => waiting.IsCompleted, 5_000), "the renter never heard its reactor stopped");

            Assert.Equal("renter: ObjectDisposedException, item disposed: True",
                $"renter: {waiting.Exception?.InnerException?.GetType().Name ?? waiting.Status.ToString()}, item disposed: {only.Disposed}");
        });

        runner.Test("ring pool: a thread that ran one reactor and then runs another rents from the second's pool", () =>
        {
            string got = "";
            var thread = new Thread(() =>
            {
                foreach (string name in new[] { "first", "second" })
                {
                    new Reactor(0, Bare())
                    {
                        OnStart = r =>
                        {
                            new RingPool<Tag>(r).Add(new Tag(name));   // the first one is never disposed
                            Tag item = RingPool<Tag>.RentAsync().Result;
                            got = item.ToString();
                            RingPool<Tag>.Return(item);
                            r.Stop();
                        },
                    }.Run();
                }
            }) { IsBackground = true, Name = "ring-pool-two-reactors" };
            thread.Start();
            Assert.True(thread.Join(10_000), "the reactors did not run and stop");
            Assert.Equal("second", got);
        });

    }

    // A reactor with no listener, for the tests that run one on a thread of their own.
    private static ServerConfig Bare() => new() { ReactorCount = 1, Tcp = null, Udp = null, RecvBufferSize = 4096, RecvSlots = 64 };

    private static string Ask(Socket client, string message, string expected)
        => MoveFleet.Receive(Send(client, message), expected.Length + 1).TrimEnd('\n');

    // A rent on the reactor's thread, which has to be served at once, given back there: the item's name.
    private static string RentOn(Reactor reactor)
    {
        Tag held = HoldOn(reactor);
        Moves.On(reactor, () => RingPool<Tag>.Return(held));
        return held.ToString();
    }

    // A rent on the reactor's thread, which has to be served at once, kept.
    private static Tag HoldOn(Reactor reactor)
    {
        Tag? held = null;
        Moves.On(reactor, () =>
        {
            ValueTask<Tag> rent = RingPool<Tag>.RentAsync();
            held = rent.IsCompletedSuccessfully ? rent.Result : null;
        });
        return held ?? throw new Exception($"a rent on reactor {reactor.ShardIndex} was not served at once");
    }

    // Each reactor's pool holds its own item and only it, read on its reactor.
    private static void AssertOwnItems(MoveFleet fleet, RingPool<Tag>[] pools, string after)
    {
        string a = "", b = "";
        Moves.On(fleet.A, () => a = string.Join(",", IdleOf(pools[0])));
        Moves.On(fleet.B, () => b = string.Join(",", IdleOf(pools[1])));
        Assert.True(a == "a" && b == "b", $"after {after}, A's pool holds [{a}] and B's [{b}], not [a] and [b]");
    }

    private static Queue<TaskCompletionSource<T>> WaitersOf<T>(RingPool<T> pool) where T : class => PoolOf<T>.Waiters(pool);

    private static Stack<T> IdleOf<T>(RingPool<T> pool) where T : class => PoolOf<T>.Idle(pool);

    private static class PoolOf<T> where T : class
    {
        [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_waiters")]
        public static extern ref Queue<TaskCompletionSource<T>> Waiters(RingPool<T> pool);

        [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_idle")]
        public static extern ref Stack<T> Idle(RingPool<T> pool);
    }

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

    // Per message: the reactor it was read on, then the item rented and the reactor the rent resumed on, or that the rent
    // was refused.
    private static async Task RentAndTell(TcpConnection conn)
    {
        try
        {
            while ((await MoveFleet.ReadText(conn)).Length > 0)
            {
                string line = $"read on {Reactor.Current!.ShardIndex}, ";
                try
                {
                    Tag item = await RingPool<Tag>.RentAsync();
                    line += $"rented {item} on {Reactor.Current?.ShardIndex.ToString() ?? "-"}";
                    RingPool<Tag>.Return(item);
                }
                catch (InvalidOperationException e) when (e.Message.Contains("a rent takes the pool of the reactor it runs on"))
                {
                    line += $"refused: {e.GetType().Name}";
                }
                conn.Write(Encoding.ASCII.GetBytes(line + "\n"));
                await conn.FlushAsync();
            }
        }
        finally
        {
            conn.DecRef();
        }
    }

    // A pooled item that says which one it is.
    private sealed class Tag(string name)
    {
        public override string ToString() => name;
    }

    // A pooled item that says whether it was disposed.
    private sealed class Disposable : IDisposable
    {
        public bool Disposed { get; private set; }

        public void Dispose() => Disposed = true;
    }
}
