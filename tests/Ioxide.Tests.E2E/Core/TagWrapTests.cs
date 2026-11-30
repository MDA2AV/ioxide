using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A tag's generation, against a recv buffer handed back late (#668). Without Rebalance a connection stamps its receives
/// with its tag (TcpConnection.Stamp), and on a ring of its own a buffer goes back through
/// EnqueueReturnQIncremental(slot, stamp, bid), which takes it for the connection now in that slot if the tag is that
/// connection's. The tag's generation is the reactor's count of connections, so one 65536 connections later in the same
/// slot - the same pooled object, with the same ring memory, once the pool is small - has the same low 16 bits, which is
/// all of it a completion carries. A return judged by those alone took a reference of the later life's: its buffer went
/// back to the kernel while its handler still read it, and the peer's next bytes overwrote it. With Rebalance (a fleet of
/// two) the stamp is the object's life, and its life 65536 on has the same low 16 bits. Here the 65536 connections, or
/// lives, are made by setting the reactor's count, or the pooled object's.
/// </summary>
internal static class TagWrapTests
{
    private const int GraceMs = 4_000;
    private const int BufferBytes = 1024;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_tcpGeneration")]
    private static extern ref int TcpGenerationOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_generation")]
    private static extern ref int GenerationOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "Movable")]
    private static extern ref bool MovableOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "KernelDone")]
    private static extern ref bool[]? KernelDoneOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_pool")]
    private static extern ref Stack<TcpConnection> PoolOf(Reactor reactor);

    private sealed class Rig
    {
        public readonly BlockingCollection<TcpConnection> Accepted = new();
        public readonly ConcurrentQueue<TcpConnection> Lives = new();
        public readonly List<SpscRecvRing.Item> FirstHeld = [];
        public readonly TaskCompletionSource FirstDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<List<SpscRecvRing.Item>> SecondHolding = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Check = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<string> Verdict = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int FirstSlot, FirstTag, FirstLife, SecondSlot, SecondTag, SecondLife;
        public bool FirstMovable, SecondMovable;
    }

    public static void Register(Runner runner)
    {
        bool noIncremental = !TestServer.KernelAtLeast(6, 12);

        runner.Test("tags: incremental: a buffer handed back after its life does not reach the next life in its slot whose 16-bit tag is the same", () =>
        {
            Assert.Equal("intact", LateReturnIntoTheNextLife(rebalance: false, wrap: true));
        }, skip: noIncremental, timeoutMs: 60_000);

        runner.Test("tags: incremental: control: the same late return, with the next life's tag another, is dropped", () =>
        {
            Assert.Equal("intact", LateReturnIntoTheNextLife(rebalance: false, wrap: false));
        }, skip: noIncremental, timeoutMs: 60_000);

        runner.Test("tags: incremental, Rebalance: a buffer handed back after its life does not reach the object's life 65,536 on, whose 16 bits are the same", () =>
        {
            Assert.Equal("intact", LateReturnIntoTheNextLife(rebalance: true, wrap: true));
        }, skip: noIncremental, timeoutMs: 60_000);

        runner.Test("tags: incremental, Rebalance: control: the same late return, with the object's next life one on, is dropped", () =>
        {
            Assert.Equal("intact", LateReturnIntoTheNextLife(rebalance: true, wrap: false));
        }, skip: noIncremental, timeoutMs: 60_000);
    }

    // Without Rebalance one reactor; with it a fleet of two, both lives on the first: its pool holds one object.
    private static string LateReturnIntoTheNextLife(bool rebalance, bool wrap)
    {
        var rig = new Rig();
        var config = new ServerConfig
        {
            Udp = null,
            Incremental = new IncrementalOptions { MaxConnections = 4, RecvSlots = 4, RecvBufferSize = BufferBytes },
            Tcp = new TcpOptions { PoolMax = 1, RecvQueueEntries = 16, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        };
        int port;
        Reactor reactor;
        if (rebalance)
        {
            Reactor[] reactors;
            (port, reactors, _) = TestServer.StartFleet(2, (_, conn) => Handle(conn, rig), config with { Tcp = MoveFleet.Movable(config.Tcp!) });
            reactor = reactors[0];
        }
        else
        {
            (port, reactor, _) = TestServer.StartConfigured((_, conn) => Handle(conn, rig), config);

            // The harness's listen probe goes into the pool first, so both lives take its object.
            Assert.True(SpinWait.SpinUntil(() => PoolOf(reactor).Count == 1, GraceMs), "the listen probe's connection never reached the pool");
            while (rig.Accepted.TryTake(out _))
            {
            }
        }

        // The first life takes four one-byte deliveries into its ring's first buffer, keeps them, and lets go.
        using (Socket first = Connect(port, reactor, rig))
        {
            foreach (byte b in "1234"u8.ToArray())
            {
                first.Send([b]);
                Thread.Sleep(20);   // apart, so each is a slice of its own
            }
            Assert.True(rig.FirstDone.Task.Wait(GraceMs), "the first life never let go");
        }
        Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, GraceMs), "the first life was never recycled");

        if (wrap && rebalance)
        {
            TcpConnection pooled = rig.Lives.ToArray()[0];
            Moves.On(reactor, () => GenerationOf(pooled) = rig.FirstLife + 65_536);   // the object's next life: 65,536 on
        }
        else if (wrap)
        {
            Moves.On(reactor, () => TcpGenerationOf(reactor) = rig.FirstTag + ushort.MaxValue);   // the next tag: FirstTag + 65536
        }

        // The next life, on the same object and in the same slot, fills its ring's first buffer and holds it.
        using Socket second = Connect(port, reactor, rig);
        second.Send(Enumerable.Repeat((byte)'A', BufferBytes).ToArray());
        Assert.True(rig.SecondHolding.Task.Wait(GraceMs), "the second life never got its first buffer");
        TcpConnection[] lives = rig.Lives.ToArray();
        Assert.True(lives.Length == 2 && ReferenceEquals(lives[0], lives[1]) && rig.SecondSlot == rig.FirstSlot,
            "control: the two lives were not one pooled object in one slot");
        Assert.True(rig.FirstMovable == rebalance && rig.SecondMovable == rebalance,
            $"control: lives that can move {rig.FirstMovable} and {rig.SecondMovable}, with Rebalance {(rebalance ? "on" : "off")}");
        int was = rebalance ? rig.FirstLife : rig.FirstTag, now = rebalance ? rig.SecondLife : rig.SecondTag;
        Assert.True(((ushort)now == (ushort)was) == wrap && now != was,
            $"control: {(rebalance ? "lives" : "tags")} {was} and {now}, with the wrap {(wrap ? "made" : "not made")}");
        bool full = false;
        Moves.OnItsReactor(lives[1], _ => full = KernelDoneOf(lives[1])![0]);
        Assert.True(full, "control: the second life's first buffer is not full");

        // Late: the first life's slices go back now, from this thread, as a handler that let go before handing back does.
        foreach (SpscRecvRing.Item item in rig.FirstHeld)
        {
            lives[0].ReturnBuffer(in item);
        }
        Thread.Sleep(50);

        // Four buffers more: the ring's other three, then whichever went back to it.
        for (int i = 0; i < 4; i++)
        {
            second.Send(Enumerable.Repeat((byte)'B', BufferBytes).ToArray());
            Thread.Sleep(10);
        }
        Thread.Sleep(100);

        rig.Check.SetResult();
        Assert.True(rig.Verdict.Task.Wait(GraceMs), "the second life never looked at what it holds");
        return rig.Verdict.Task.Result;
    }

    private static async Task Handle(TcpConnection conn, Rig rig)
    {
        rig.Accepted.Add(conn);
        RecvSnapshot snapshot = await conn.ReadAsync();
        var held = new List<SpscRecvRing.Item>();
        long bytes = Take(conn, snapshot, held);
        if (bytes == 0)
        {
            conn.DecRef();   // the harness's listen probe, or a client of the fleet's other reactor, closed at once
            return;
        }

        rig.Lives.Enqueue(conn);
        bool first = rig.Lives.Count == 1;
        if (first)
        {
            rig.FirstSlot = Moves.SlotOf(conn);
            rig.FirstTag = Moves.TagGenOf(conn);
            rig.FirstLife = GenerationOf(conn);
            rig.FirstMovable = MovableOf(conn);
        }
        else
        {
            rig.SecondSlot = Moves.SlotOf(conn);
            rig.SecondTag = Moves.TagGenOf(conn);
            rig.SecondLife = GenerationOf(conn);
            rig.SecondMovable = MovableOf(conn);
        }

        try
        {
            long want = first ? 4 : BufferBytes;
            while (bytes < want && !snapshot.IsClosed)
            {
                snapshot = await conn.ReadAsync();
                bytes += Take(conn, snapshot, held);
            }

            if (first)
            {
                rig.FirstHeld.AddRange(held);   // kept past the life, to be handed back late
                return;
            }

            rig.SecondHolding.SetResult(held);
            await rig.Check.Task;

            // What it holds is its first buffer's bytes, all 'A', for as long as it holds them.
            foreach (SpscRecvRing.Item item in held)
            {
                if (item.AsSpan().ContainsAnyExcept((byte)'A'))
                {
                    rig.Verdict.SetResult($"changed under its handler: a slice of buffer {item.Bid} it holds now reads \"{(char)item.AsSpan()[item.Len - 1]}\"");
                    return;
                }
            }
            rig.Verdict.SetResult("intact");
        }
        finally
        {
            if (first)
            {
                conn.DecRef();
                rig.FirstDone.SetResult();
            }
            else
            {
                foreach (SpscRecvRing.Item item in held)
                {
                    conn.ReturnBuffer(in item);
                }
                conn.DecRef();
            }
        }
    }

    private static long Take(TcpConnection conn, RecvSnapshot snapshot, List<SpscRecvRing.Item> held)
    {
        long bytes = 0;
        while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
        {
            if (item.HasBuffer)
            {
                bytes += item.Len;
                held.Add(item);
            }
        }
        return bytes;
    }

    // A client whose connection the given reactor took: the kernel picks among a fleet's, so as many tries as that takes.
    private static Socket Connect(int port, Reactor on, Rig rig)
    {
        for (int attempt = 0; attempt < 200; attempt++)
        {
            var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
            {
                NoDelay = true,
                ReceiveTimeout = GraceMs,
                SendTimeout = GraceMs,
            };
            socket.Connect(IPAddress.Loopback, port);
            Assert.True(rig.Accepted.TryTake(out TcpConnection? conn, GraceMs), "the connection was never accepted");
            if (ReferenceEquals(conn!.Reactor, on))
            {
                return socket;
            }
            socket.Dispose();
        }
        throw new Exception("200 connections, and none came to the reactor asked for");
    }
}
