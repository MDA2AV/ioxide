using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// Recvs parked on -ENOBUFS (restarted however late their -ENOBUFS is seen): what StarvedRecvTests leaves out.
/// </summary>
internal static class StarvedRecvEdgeTests
{
    private const int ENOBUFS = 105;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvStarved")]
    private static extern ref List<ulong> LineOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ringHeadReadable")]
    private static extern ref bool RingHeadReadableOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_tcpGeneration")]
    private static extern ref int TcpGenerationOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_returnedBuffers")]
    private static extern ref long ReturnedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_rearmedFor")]
    private static extern ref long RearmedForOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnTcpRecvCompletionShared")]
    private static extern void RecvCompletedShared(Reactor reactor, int slot, ushort gen, int res, uint flags);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recv")]
    private static extern ref SpscRecvRing QueueOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_Count")]
    private static extern int CountOf(SpscRecvRing ring);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_HandlerReleased")]
    private static extern bool HandlerReleasedOf(TcpConnection conn);

    public static void Register(Runner runner)
    {
        RegisterLetGo(runner);
        RegisterStaleName(runner);
        RegisterProbeNamedZero(runner);
    }

    // A recv parked on an empty shared ring whose buffers a connection its handler let go holds for nobody: the sweep hands
    // those back (TcpSweep, "a recv parked on -ENOBUFS waiting for the buffers of the shared ring that connections their
    // handler let go still hold"), but only while it sees a waiter. Before 6.8 the tick's probe has just taken the only one
    // out of the line to restart it, so the sweep sees none; the probe finds the ring empty and parks again, two passes
    // settle it, and the next tick goes the same way. Main counted the waiter, as 6.8's path still does. Other work on the
    // reactor that takes no recv buffer is what makes those two passes before every tick: sends, timers, client operations,
    // posts; here a post every 20 ms. A reactor with nothing else to do has its tick come first, finds the probe unsettled,
    // doesn't probe, and the sweep hands the buffers back.
    private static void RegisterLetGo(Runner runner)
    {
        foreach (bool headReadable in new[] { true, false })
        {
            string name = headReadable
                ? "starved recv: shared ring: a lone waiter whose buffers a let-go connection holds is restarted by the next tick on a reactor with other work"
                : "starved recv: shared ring: before 6.8 a lone waiter whose buffers a let-go connection holds is restarted by the next tick on a reactor with other work";
            void Body()
            {
                using var rig = new Rig(SharedRing(slots: 4));
                if (!headReadable)
                {
                    rig.On(() => RingHeadReadableOf(rig.Reactor) = false);   // as on a kernel before 6.8
                }

                // A connection that took every buffer of the ring and whose handler then let go, its peer silent.
                var end = new TaskCompletionSource();   // inline: completed on the reactor, the handler ends there
                (Socket letGoClient, TcpConnection letGo) = rig.Connect(c => LeaveQueued(c, end.Task));
                letGoClient.Send(new byte[4 * 1024]);
                Assert.True(SpinWait.SpinUntil(() => rig.On(() => Queued(letGo)) == 4, 5_000), "the ring's four buffers never got to the let-go connection's queue");

                (Socket waiterClient, TcpConnection waiter) = rig.Connect(Echo);
                rig.AwaitParked(waiter);
                waiterClient.Send("ping"u8);
                Assert.True(!rig.IsParked(letGo), "the let-go connection's own recv parked, which hands its buffers back by itself");

                using var work = new OtherWork(rig.Reactor, everyMs: 20);
                rig.On(() => end.SetResult());
                Assert.True(rig.On(() => HandlerReleasedOf(letGo)), "the handler never let go");

                Assert.Equal("ping", Receive(waiterClient, 4, 8 * Reactor.TickMs,
                    "the waiter was never answered: the buffers the let-go connection holds were never handed back"));
                GC.KeepAlive(letGoClient);
            }

            runner.Test(name, Body);
        }
    }

    // What else a reactor does that takes no recv buffer, as a post now and then: until disposed.
    private sealed class OtherWork : IDisposable
    {
        private readonly Thread _thread;
        private volatile bool _over;

        public OtherWork(Reactor reactor, int everyMs)
        {
            _thread = new Thread(() =>
            {
                while (!_over)
                {
                    reactor.ScheduleOnReactor(static _ => { }, null);
                    Thread.Sleep(everyMs);
                }
            }) { IsBackground = true, Name = "test-other-work" };
            _thread.Start();
        }

        public void Dispose()
        {
            _over = true;
            _thread.Join();
        }
    }

    // A let-go connection's handler: it reads once, takes nothing, and waits for the test to end it, on the reactor.
    private static async Task LeaveQueued(TcpConnection conn, Task end)
    {
        await conn.ReadAsync();
        await end;
    }

    private static async Task Echo(TcpConnection conn)
    {
        while (true)
        {
            RecvSnapshot snapshot = await conn.ReadAsync();
            var echo = new List<byte>();
            while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
            {
                if (item.HasBuffer)
                {
                    echo.AddRange(item.AsSpan().ToArray());
                    conn.ReturnBuffer(in item);
                }
            }
            if (echo.Count > 0)
            {
                conn.Write(echo.ToArray());
                await conn.FlushAsync();
            }
            if (snapshot.IsClosed)
            {
                return;
            }
        }
    }

    // A parked connection whose send fails is torn down by the send path (OnSendCompletion, FinishSend): there is no recv
    // to end, so the teardown takes its name out of the line itself. A pass, and the tick, drop a dead name only when they
    // come to it at the front of the line, so on a ring that stays short a dead name can stay for as long as the waiters
    // before it wait. Tags are 16 bits: a later connection in that slot whose generation is 65536 on answers to it, and
    // the pass that comes to the dead name arms that connection's recv a second time: a cancel by its tag then ends only one
    // of the two. Here the 65536 lives are made by setting the reactor's count, with no pool, so the next connection is made
    // at its accept and takes the count then.
    private static void RegisterStaleName(Runner runner)
    {
        runner.Test("starved recv: shared ring: the name of a parked connection a failed send tore down is not answered by the next connection in its slot with the same 16-bit tag", () =>
        {
            var held = new ConcurrentQueue<SpscRecvRing.Item>();
            using var fleet = new MoveFleet(1, conn => HoldOrTell(conn, held), SmallRings(poolMax: 0));
            Reactor a = fleet.A;

            // Every buffer of A's ring held.
            (Socket holderClient, TcpConnection holder) = fleet.Connect(a);
            var hold = new byte[4 * 1024];
            hold[0] = (byte)'H';
            holderClient.Send(hold);
            Assert.True(SpinWait.SpinUntil(() => held.Count == 4, 5_000), "the holder never held the ring's four buffers");

            // Parked as it is accepted, then reset by its peer, and torn down by the send that fails on it.
            (Socket deadClient, TcpConnection dead) = fleet.Connect(a);
            Assert.True(SpinWait.SpinUntil(() => OnA(a, () => LineOf(a).Contains(NameOf(dead))), 5_000), "its recv never parked");
            int slot = Moves.SlotOf(dead), generation = Moves.GenerationOf(dead);
            ulong deadName = NameOf(dead);
            deadClient.LingerState = new LingerOption(true, 0);
            deadClient.Close();
            Thread.Sleep(50);
            Moves.On(a, () =>
            {
                dead.Write("x"u8);
                _ = dead.FlushAsync();
            });
            Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(a) == 1, 5_000), "the failed send never tore the parked connection down");
            Thread.Sleep(3 * Reactor.TickMs);   // ticks, which find the ring still empty
            Assert.True(!OnA(a, () => LineOf(a).Contains(deadName)), "the teardown left the parked connection's name in the line");

            // The next connection takes the slot; the reactor's count set as if 65535 others had come and gone meanwhile.
            Moves.On(a, () => TcpGenerationOf(a) = generation + ushort.MaxValue);
            (Socket client, TcpConnection conn) = fleet.Connect(a);
            Assert.True(Moves.SlotOf(conn) == slot && (ushort)Moves.GenerationOf(conn) == (ushort)generation,
                $"the new connection is in slot {Moves.SlotOf(conn)} with tag {(ushort)Moves.GenerationOf(conn)}, not {slot} and {(ushort)generation}");
            Assert.True(SpinWait.SpinUntil(() => OnA(a, () => LineOf(a).Contains(NameOf(conn))), 5_000), "its recv never parked");

            // The ring's buffers back: the next pass restarts whoever the line names.
            Moves.On(a, () =>
            {
                while (held.TryDequeue(out SpscRecvRing.Item item))
                {
                    holder.ReturnBuffer(in item);
                }
            });
            Assert.True(SpinWait.SpinUntil(() => OnA(a, () => LineOf(a).Count == 0), 5_000), "the pass never restarted the waiter");
            Assert.Equal("0a", MoveFleet.Exchange(client, "a"));
        });
    }

    private static bool OnA(Reactor a, Func<bool> body)
    {
        bool result = false;
        Moves.On(a, () => result = body());
        return result;
    }

    // A connection whose first byte is 'H' holds every buffer it gets, in the queue given; any other answers each delivery
    // with the digit of its reactor and the delivery.
    private static async Task HoldOrTell(TcpConnection conn, ConcurrentQueue<SpscRecvRing.Item> held)
    {
        bool? holding = null;
        while (true)
        {
            RecvSnapshot snapshot = await conn.ReadAsync();
            var text = new StringBuilder();
            while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
            {
                if (!item.HasBuffer)
                {
                    continue;
                }
                holding ??= item.AsSpan()[0] == (byte)'H';
                if (holding == true)
                {
                    held.Enqueue(item);
                    continue;
                }
                text.Append(Encoding.ASCII.GetString(item.AsSpan()));
                conn.ReturnBuffer(in item);
            }
            if (text.Length > 0)
            {
                conn.Write(Encoding.ASCII.GetBytes($"{Reactor.Current!.ShardIndex}{text}"));
                await conn.FlushAsync();
            }
            if (snapshot.IsClosed)
            {
                return;
            }
        }
    }

    // Before 6.8 the tick restarts the oldest waiter alone and records it in _starvedProbe, where 0 stands for none. A name
    // is (generation << 32) | slot, and the connection in slot 0 whose generation is a multiple of 65536 is named 0:
    // probed, it is recorded as no probe, so its having found a buffer restarts nobody and the rest of the line waits a
    // tick for each of them. As StarvedRecvTests' "before 6.8 a tick restarts the oldest waiter alone, and the rest once it
    // has found a buffer", with the oldest named 0.
    private static void RegisterProbeNamedZero(Runner runner)
    {
        runner.Test("starved recv: shared ring: before 6.8 a probe named 0 (slot 0, generation 65536) has the rest of the line restarted once it has found a buffer", () =>
        {
            using var rig = new Rig(SharedRing(slots: 4, poolMax: 0));
            // The harness's start-up probe is accepted from the backlog whenever the reactor gets to it, and takes a number
            // from the count as it comes and as it goes: once it has done both, nothing else does before the connections here.
            Assert.True(SpinWait.SpinUntil(() => Moves.SlotsOn(rig.Reactor) >= 1 && Moves.LiveOn(rig.Reactor) == 0, 5_000),
                "the start-up probe's connection never came and went");
            rig.On(() =>
            {
                RingHeadReadableOf(rig.Reactor) = false;   // as on a kernel before 6.8
                TcpGenerationOf(rig.Reactor) = ushort.MaxValue;   // the next connection, made at its accept, has generation 65536
            });

            var oldestHeld = new ConcurrentQueue<SpscRecvRing.Item>();
            (Socket oldestClient, TcpConnection oldest) = rig.Connect(conn => Hold(conn, oldestHeld));
            Assert.Equal(0UL, NameOf(oldest));

            var holderHeld = new ConcurrentQueue<SpscRecvRing.Item>();
            (Socket holderClient, TcpConnection holder) = rig.Connect(conn => Hold(conn, holderHeld));
            holderClient.Send(new byte[4 * 1024]);
            Assert.True(SpinWait.SpinUntil(() => holderHeld.Count == 4, 5_000), "the holder never held the ring's four buffers");
            oldestClient.Send("1"u8);
            rig.AwaitParked(oldest);
            (Socket nextClient, TcpConnection next) = rig.Connect(Echo);
            rig.AwaitParked(next);
            nextClient.Send("2"u8);

            // As when the loop missed them: out of the line, the holder's buffers back, nothing counted for them, parked again.
            rig.On(() =>
            {
                List<ulong> line = LineOf(rig.Reactor);
                ulong[] names = line.ToArray();
                line.Clear();
                while (holderHeld.TryDequeue(out SpscRecvRing.Item item))
                {
                    holder.ReturnBuffer(in item);
                }
                RearmedForOf(rig.Reactor) = ReturnedOf(rig.Reactor);
                foreach (ulong name in names)
                {
                    RecvCompletedShared(rig.Reactor, (int)(uint)name, (ushort)(name >> 32), -ENOBUFS, 0);
                }
                RearmedForOf(rig.Reactor) = ReturnedOf(rig.Reactor);
            });

            // The tick restarts the oldest alone; it holds what it gets, so only its having found a buffer restarts the next.
            Assert.True(SpinWait.SpinUntil(() => oldestHeld.Count == 1, 2_000), "the tick never restarted the oldest waiter");
            long found = Environment.TickCount64;
            Assert.Equal("2", Receive(nextClient, 1, 2_000, "the next waiter was never restarted"));
            long after = Environment.TickCount64 - found;
            Assert.True(after < Reactor.TickMs / 2, $"the next waiter waited {after} ms after the probe found a buffer: for another tick");
        });
    }

    // Holds every buffer it gets, in the queue given, until the connection ends.
    private static async Task Hold(TcpConnection conn, ConcurrentQueue<SpscRecvRing.Item> held)
    {
        while (true)
        {
            RecvSnapshot snapshot = await conn.ReadAsync();
            while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
            {
                if (item.HasBuffer)
                {
                    held.Enqueue(item);
                }
            }
            if (snapshot.IsClosed)
            {
                return;
            }
        }
    }

    private static ServerConfig SmallRings(int poolMax = 64) => new()
    {
        RecvBufferSize = 1024,
        RecvSlots = 4,
        Udp = null,
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = poolMax },
    };

    // Received and not taken yet: in the connection's queue.
    private static int Queued(TcpConnection conn) => CountOf(QueueOf(conn));

    private static ulong NameOf(TcpConnection conn) => ((ulong)(ushort)Moves.GenerationOf(conn) << 32) | (uint)Moves.SlotOf(conn);

    private static ServerConfig SharedRing(int slots, int poolMax = 8) => new()
    {
        RecvBufferSize = 1024,
        RecvSlots = slots,
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = poolMax, RecvQueueEntries = 64 },
    };

    // One reactor; each connection served as the test says, by the port its client connects from.
    private sealed class Rig : IDisposable
    {
        public readonly Reactor Reactor;
        public readonly int Port;
        private readonly ConcurrentDictionary<int, (Func<TcpConnection, Task> Handle, TaskCompletionSource<TcpConnection> Accepted)> _byPort = new();
        private readonly List<Socket> _clients = [];

        public Rig(ServerConfig config)
        {
            (Port, Reactor, _) = TestServer.StartConfigured(async conn =>
            {
                if (!_byPort.TryGetValue(PeerPortOf(conn.ClientFd), out var entry))
                {
                    return;
                }
                entry.Accepted.SetResult(conn);
                await entry.Handle(conn);
            }, config);
        }

        public (Socket Client, TcpConnection Conn) Connect(Func<TcpConnection, Task> handle)
        {
            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true, ReceiveTimeout = 5_000 };
            client.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            var accepted = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            _byPort[((IPEndPoint)client.LocalEndPoint!).Port] = (handle, accepted);
            client.Connect(IPAddress.Loopback, Port);
            Assert.True(accepted.Task.Wait(5_000), "the connection was never accepted");
            _clients.Add(client);
            return (client, accepted.Task.Result);
        }

        public T On<T>(Func<T> body)
        {
            T result = default!;
            Moves.On(Reactor, () => result = body());
            return result;
        }

        public void On(Action body) => Moves.On(Reactor, body);

        public bool IsParked(TcpConnection conn) => On(() => LineOf(Reactor).Contains(NameOf(conn)));

        public void AwaitParked(TcpConnection conn)
            => Assert.True(SpinWait.SpinUntil(() => IsParked(conn), 5_000), "the connection's recv never parked");

        public void Dispose()
        {
            foreach (Socket client in _clients)
            {
                client.Dispose();
            }
        }
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int getpeername(int fd, byte[] address, ref int length);

    private static int PeerPortOf(int fd)
    {
        var address = new byte[16];
        int length = address.Length;
        return getpeername(fd, address, ref length) == 0 ? (address[2] << 8) | address[3] : -1;
    }

    private static string Receive(Socket client, int length, int timeoutMs, string failure)
    {
        client.ReceiveTimeout = timeoutMs;
        var buffer = new byte[length];
        try
        {
            for (int got = 0; got < length;)
            {
                int n = client.Receive(buffer, got, length - got, SocketFlags.None);
                Assert.True(n > 0, $"closed after {got} of {length} bytes");
                got += n;
            }
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.TimedOut)
        {
            throw new Exception(failure);
        }
        return Encoding.ASCII.GetString(buffer);
    }
}
