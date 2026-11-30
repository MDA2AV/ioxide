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
/// Recvs parked on -ENOBUFS (restarted however late their -ENOBUFS is seen), and how they meet connections that change
/// reactors: what StarvedRecvTests and the move tests leave out.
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

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_starvedRestarted")]
    private static extern ref bool RestartedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_starvedProbe")]
    private static extern ref ulong ProbeOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "StarvedRestartMark")]
    private static extern ref long RestartMarkOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_returnedBuffers")]
    private static extern ref long ReturnedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_rearmedFor")]
    private static extern ref long RearmedForOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "RescueStarvedRecvs")]
    private static extern void RescueStarvedRecvs(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnTcpRecvCompletionShared")]
    private static extern void RecvCompletedShared(Reactor reactor, int slot, ushort gen, int res, uint flags);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recv")]
    private static extern ref SpscRecvRing QueueOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_TakenCount")]
    private static extern long TakenOf(SpscRecvRing ring);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_HandlerReleased")]
    private static extern bool HandlerReleasedOf(TcpConnection conn);

    public static void Register(Runner runner)
    {
        RegisterLetGo(runner);
        RegisterStaleName(runner);
        RegisterProbeNamedZero(runner);
        RegisterMoves(runner);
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
                (Socket letGoClient, TcpConnection letGo) = rig.Connect(LeaveQueued);
                letGoClient.Send(new byte[4 * 1024]);
                Assert.True(SpinWait.SpinUntil(() => rig.On(() => Queued(letGo)) == 4, 5_000), "the ring's four buffers never got to the let-go connection's queue");

                (Socket waiterClient, TcpConnection waiter) = rig.Connect(Echo);
                rig.AwaitParked(waiter);
                waiterClient.Send("ping"u8);
                Assert.True(!rig.IsParked(letGo), "the let-go connection's own recv parked, which hands its buffers back by itself");

                using var work = new OtherWork(rig.Reactor, everyMs: 20);
                rig.On(() => letGo.DecRef());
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

    // A let-go connection's handler: it reads once, takes nothing, and waits; the test lets go for it, on the reactor.
    private static async Task LeaveQueued(TcpConnection conn)
    {
        await conn.ReadAsync();
        await Task.Delay(Timeout.Infinite);
    }

    private static async Task Echo(TcpConnection conn)
    {
        try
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
        finally
        {
            conn.DecRef();
        }
    }

    // A parked connection whose send fails is torn down by the send path (OnSendCompletion, FinishSend), which leaves its
    // name in the line: there is no recv to end. On main any buffer back cleared the whole line; now a pass, and the tick,
    // drop a dead name only when they come to it at the front of the line, so on a ring that stays short a dead name can
    // stay for as long as the waiters before it wait. Tags are 16 bits: a later connection in that slot whose tag generation is
    // 65536 on answers to it, and the pass that comes to the dead name arms that connection's recv a second time. Here the
    // 65536 accepts are made by setting the reactor's count; the second recv shows once the connection moves, as the cancel
    // ends one of the two and the other, left on the reactor it moved from, takes the next bytes as a stale completion's.
    private static void RegisterStaleName(Runner runner)
    {
        runner.Test("starved recv: shared ring: the name of a parked connection a failed send tore down is not answered by the next connection in its slot with the same 16-bit tag", () =>
        {
            var held = new ConcurrentQueue<SpscRecvRing.Item>();
            using var fleet = new MoveFleet(2, conn => HoldOrTell(conn, held), SmallRings());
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
            int slot = Moves.SlotOf(dead), tagGen = Moves.TagGenOf(dead);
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

            // The next connection takes the slot; the reactor's count set as if 65535 others had come and gone meanwhile.
            Moves.On(a, () => TcpGenerationOf(a) = tagGen + ushort.MaxValue);
            (Socket client, TcpConnection conn) = fleet.Connect(a);
            Assert.True(Moves.SlotOf(conn) == slot && (ushort)Moves.TagGenOf(conn) == (ushort)tagGen,
                $"the new connection is in slot {Moves.SlotOf(conn)} with tag {(ushort)Moves.TagGenOf(conn)}, not {slot} and {(ushort)tagGen}");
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

            // To B; with B held, a byte sent can only be taken by a recv on A, and a recv armed there twice has one left.
            Moves.To(conn, fleet.B);
            using (Moves.Hold(fleet.B))
            {
                client.Send("b"u8);
                Thread.Sleep(200);
            }
            Assert.Equal("1b", Receive(client, 2, 2_000, "the byte sent once the connection was on B was lost: a second recv left on A took it"));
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
        try
        {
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
        finally
        {
            conn.DecRef();
        }
    }

    // Before 6.8 the tick restarts the oldest waiter alone and records it in _starvedProbe, where 0 stands for none. A name
    // is (tag generation << 32) | slot, and the connection in slot 0 whose tag generation is a multiple of 65536 is named 0:
    // probed, it is recorded as no probe, so its having found a buffer restarts nobody and the rest of the line waits a
    // tick for each of them. As StarvedRecvTests' "before 6.8 a tick restarts the oldest waiter alone, and the rest once it
    // has found a buffer", with the oldest named 0.
    private static void RegisterProbeNamedZero(Runner runner)
    {
        runner.Test("starved recv: shared ring: before 6.8 a probe named 0 (slot 0, tag generation 65536) has the rest of the line restarted once it has found a buffer", () =>
        {
            using var rig = new Rig(SharedRing(slots: 4));
            Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(rig.Reactor) == 0, 5_000), "the start-up probe's connection is still there");
            rig.On(() =>
            {
                RingHeadReadableOf(rig.Reactor) = false;   // as on a kernel before 6.8
                TcpGenerationOf(rig.Reactor) = ushort.MaxValue;   // the next connection's tag generation is 65536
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
        try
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
        finally
        {
            conn.DecRef();
        }
    }

    // What a move does to #663's own state: the probe before 6.8 is out of the line while it runs, so it can be given away;
    // and a connection's restart mark, which counts its reactor's buffers, is reset as it arrives (5e90503c).
    private static void RegisterMoves(Runner runner)
    {
        runner.Test("starved recv: shared ring: before 6.8 a probe that found a buffer and was given away still has the rest of the line restarted, not a tick later, and is served where it went", () =>
        {
            var held = new ConcurrentQueue<SpscRecvRing.Item>();
            using var fleet = new MoveFleet(2, conn => HoldOrTell(conn, held), SmallRings());
            Reactor a = fleet.A;
            (Socket holderClient, TcpConnection holder) = fleet.Connect(a);
            var hold = new byte[4 * 1024];
            hold[0] = (byte)'H';
            holderClient.Send(hold);
            Assert.True(SpinWait.SpinUntil(() => held.Count == 4, 5_000), "the holder never held the ring's four buffers");

            // The probe-to-be answers and hands its buffer back, as it must to be given away, which restarts the next one
            // in the line by the count; the two after it hold what they get, so the third has only the probe's having
            // found a buffer to restart it.
            (Socket probeClient, TcpConnection probe) = fleet.Connect(a);
            (Socket secondClient, TcpConnection _) = fleet.Connect(a);
            (Socket thirdClient, TcpConnection _) = fleet.Connect(a);
            Assert.True(SpinWait.SpinUntil(() => OnA(a, () => LineOf(a).Count == 3), 5_000), "the three recvs never parked");
            probeClient.Send("1"u8);
            secondClient.Send("H2"u8);
            thirdClient.Send("H3"u8);

            // In one go on A, so no tick comes between: all three parked with the ring's buffers back and nothing counted
            // for them, as when the loop missed it; the tick's rescue before 6.8, which restarts the oldest alone; and that
            // one given to B as it is restarted, as a busy reactor gives the next connection it sees receive.
            Moves.On(a, () =>
            {
                RingHeadReadableOf(a) = false;
                List<ulong> line = LineOf(a);
                ulong[] names = line.ToArray();
                line.Clear();
                while (held.TryDequeue(out SpscRecvRing.Item item))
                {
                    holder.ReturnBuffer(in item);
                }
                RearmedForOf(a) = ReturnedOf(a);
                foreach (ulong name in names)
                {
                    RecvCompletedShared(a, (int)(uint)name, (ushort)(name >> 32), -ENOBUFS, 0);
                }
                RearmedForOf(a) = ReturnedOf(a);
                RescueStarvedRecvs(a);
                Assert.Equal(NameOf(probe), ProbeOf(a));
                Assert.True(Moves.StartMove(a, probe, fleet.B), "the probe's move was refused");
            });

            Assert.Equal("01", Receive(probeClient, 2, 2_000, "the probe never found its buffer"));
            long found = Environment.TickCount64;
            Assert.True(SpinWait.SpinUntil(() => held.Count == 2, 2_000), $"the waiters after the probe hold {held.Count} buffers, not 2");
            long after = Environment.TickCount64 - found;
            Assert.True(after < Reactor.TickMs / 2, $"the last waiter waited {after} ms after the probe found a buffer: for another tick");

            Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(probe, fleet.B), 5_000), Moves.Describe(probe));
            Assert.Equal("1x", MoveFleet.Exchange(probeClient, "x"));
            Assert.Equal(0L, RestartMarkOf(probe));
            GC.KeepAlive(secondClient);
            GC.KeepAlive(thirdClient);
        });

        runner.Test("starved recv: shared ring: a connection that arrives with another reactor's restart mark and parks late is restarted in the next pass for the buffers that came back meanwhile", () =>
        {
            var held = new ConcurrentQueue<SpscRecvRing.Item>();
            using var fleet = new MoveFleet(2, conn => HoldOrTell(conn, held), SmallRings());
            Reactor b = fleet.B;
            (Socket client, TcpConnection conn) = fleet.Connect(fleet.A);
            Assert.Equal("0a", MoveFleet.Exchange(client, "a"));

            // B's ring all held, so the recv B arms for it parks at once.
            (Socket holderClient, TcpConnection holder) = fleet.Connect(b);
            var hold = new byte[4 * 1024];
            hold[0] = (byte)'H';
            holderClient.Send(hold);
            Assert.True(SpinWait.SpinUntil(() => held.Count == 4, 5_000), "the holder never held B's four buffers");

            Moves.OnItsReactor(conn, reactor => RestartMarkOf(conn) = ReturnedOf(reactor) + (1L << 40));   // A's count, far past B's
            Moves.To(conn, b);
            Assert.True(SpinWait.SpinUntil(() => OnA(b, () => LineOf(b).Contains(NameOf(conn))), 5_000), "its recv on B never parked");

            // Its -ENOBUFS taken out of the line, as one still on its way; B's buffers back with nobody waiting; then seen.
            ulong entry = 0;
            Moves.On(b, () =>
            {
                LineOf(b).Remove(entry = NameOf(conn));
                while (held.TryDequeue(out SpscRecvRing.Item item))
                {
                    holder.ReturnBuffer(in item);
                }
            });
            AfterAPass(b);
            Moves.On(b, () =>
            {
                RecvCompletedShared(b, (int)(uint)entry, (ushort)(entry >> 32), -ENOBUFS, 0);
                RestartedOf(b) = true;   // the next tick leaves it to the loop
            });
            AfterAPass(b);
            Assert.True(!OnA(b, () => LineOf(b).Contains(entry)), "the pass after its late -ENOBUFS didn't restart it: the count it found was nothing");
            Assert.Equal("1b", MoveFleet.Exchange(client, "b"));
        });
    }

    private static ServerConfig SmallRings() => new()
    {
        RecvBufferSize = 1024,
        RecvSlots = 4,
        Udp = null,
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 64 },
    };

    // Once this returns, the reactor has run a whole pass since: a timeout submitted on it completes past that pass's enter.
    private static void AfterAPass(Reactor reactor)
    {
        var done = new Done();
        Moves.On(reactor, () => reactor.SubmitTimeout(1_000_000, done));
        Assert.True(done.Event.Wait(5_000), "the reactor never came round");
    }

    private sealed class Done : IRingCompletion
    {
        public readonly ManualResetEventSlim Event = new();

        public void Complete(int result) => Event.Set();
    }

    // Received and not taken yet: in the connection's queue.
    private static long Queued(TcpConnection conn)
    {
        SpscRecvRing queue = QueueOf(conn);
        return queue.SnapshotTail() - TakenOf(queue);
    }

    private static ulong NameOf(TcpConnection conn) => ((ulong)(ushort)Moves.TagGenOf(conn) << 32) | (uint)Moves.SlotOf(conn);

    private static ServerConfig SharedRing(int slots) => new()
    {
        RecvBufferSize = 1024,
        RecvSlots = slots,
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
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
            (Port, Reactor, _) = TestServer.StartConfigured(async (_, conn) =>
            {
                if (!_byPort.TryGetValue(PeerPortOf(conn.ClientFd), out var entry))
                {
                    conn.DecRef();   // the start-up probe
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
