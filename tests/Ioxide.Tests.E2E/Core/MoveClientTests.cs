using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.file;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="RingPool{T}"/>, the building block of the per-reactor client pools, as a handler meets it when its connection
/// changes reactors (<see cref="TcpOptions.Rebalance"/>). A pool is rented on its own reactor, or on a thread that runs none:
/// a handler takes it with <see cref="RingPool{T}.Current"/> where it rents, and one that keeps the pool of the reactor its
/// connection was accepted on is refused at a rent on another.
/// </summary>
internal static class MoveClientTests
{
    public static void Register(Runner runner)
    {
        runner.Test("ring pool: Current is the pool made for the reactor the calling thread runs, and throws on a thread that runs none", () =>
        {
            var pools = new RingPool<object>[2];
            using var fleet = new MoveFleet(2, static conn => { conn.DecRef(); return Task.CompletedTask; },
                onStart: (i, r) => pools[i] = new RingPool<object>(r));

            RingPool<object>? onA = null, onB = null;
            Moves.On(fleet.A, () => onA = RingPool<object>.Current);
            Moves.On(fleet.B, () => onB = RingPool<object>.Current);
            Assert.True(ReferenceEquals(onA, pools[0]), "Current on A is not A's pool");
            Assert.True(ReferenceEquals(onB, pools[1]), "Current on B is not B's pool");
            Assert.Throws<InvalidOperationException>(() => _ = RingPool<object>.Current, "No RingPool<Object> on this thread");
        });

        runner.Test("ring pool under moves: a handler keeping the pool of the reactor its connection was accepted on is refused at a rent after the connection moved, and the pool keeps its item", () =>
        {
            RingPool<object> pool = null!;
            using var fleet = new MoveFleet(2, conn => RentAndTell(conn, pool), onStart: (i, r) =>
            {
                if (i == 0)
                {
                    pool = new RingPool<object>(r);
                    pool.Return(new object());
                }
            });
            (Socket client, TcpConnection conn) = fleet.Connect();

            Assert.Equal("read on 0, rented on 0", Ask(client, "one", "read on 0, rented on 0"));
            Moves.To(conn, fleet.B);
            Assert.Equal("read on 1, refused: InvalidOperationException", Ask(client, "two", "read on 1, refused: InvalidOperationException"));

            bool kept = false;
            Moves.On(fleet.A, () => kept = pool.RentAsync().IsCompletedSuccessfully);
            Assert.True(kept, "the refused rent took the pool's item");
        });

        runner.Test("ring pool: a rent on a thread that runs no reactor is served, and its item, returned from that thread, goes on to the handler waiting on the pool's reactor, which goes on there", () =>
        {
            RingPool<object> pool = null!;
            using var fleet = new MoveFleet(2, conn => RentAndTell(conn, pool), onStart: (i, r) =>
            {
                if (i == 0)
                {
                    pool = new RingPool<object>(r);
                    pool.Return(new object());
                }
            });
            (Socket client, TcpConnection _) = fleet.Connect();

            object held = pool.RentAsync().AsTask().Result;   // on the test's thread, which runs no reactor
            client.Send("one"u8);
            Assert.True(SpinWait.SpinUntil(() => WaitersOf(pool).Count == 1, 5_000), "the handler never waited for an item");
            pool.Return(held);   // from the test's thread: the handler goes on on A, where it rented
            Assert.Equal("read on 0, rented on 0", MoveFleet.Receive(client, "read on 0, rented on 0".Length + 1).TrimEnd('\n'));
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

    }

    private static string Ask(Socket client, string message, string expected)
        => MoveFleet.Receive(Send(client, message), expected.Length + 1).TrimEnd('\n');

    private static Queue<TaskCompletionSource<T>> WaitersOf<T>(RingPool<T> pool) where T : class => PoolOf<T>.Waiters(pool);

    private static class PoolOf<T> where T : class
    {
        [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_waiters")]
        public static extern ref Queue<TaskCompletionSource<T>> Waiters(RingPool<T> pool);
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

    // Per message: the reactor it was read on, and the one the rent resumed on, or that the rent was refused.
    private static async Task RentAndTell(TcpConnection conn, RingPool<object> pool)
    {
        try
        {
            while ((await MoveFleet.ReadText(conn)).Length > 0)
            {
                string line = $"read on {Reactor.Current!.ShardIndex}, ";
                try
                {
                    object item = await pool.RentAsync();
                    line += $"rented on {Reactor.Current?.ShardIndex.ToString() ?? "-"}";
                    pool.Return(item);
                }
                catch (InvalidOperationException e) when (e.Message.Contains("rented on another reactor than its own"))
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
}
