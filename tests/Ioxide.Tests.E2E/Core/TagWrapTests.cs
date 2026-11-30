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
/// back to the kernel while its handler still read it, and the peer's next bytes overwrote it. Here the 65536 connections
/// are made by setting the reactor's count. (A connection that can move stamps its life instead: LateReturnTests, Unit.)
/// </summary>
internal static class TagWrapTests
{
    private const int GraceMs = 4_000;
    private const int BufferBytes = 1024;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_tcpGeneration")]
    private static extern ref int TcpGenerationOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "KernelDone")]
    private static extern ref bool[]? KernelDoneOf(TcpConnection conn);

    private sealed class Rig
    {
        public readonly ConcurrentQueue<TcpConnection> Lives = new();
        public readonly List<SpscRecvRing.Item> FirstHeld = [];
        public readonly TaskCompletionSource FirstDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<List<SpscRecvRing.Item>> SecondHolding = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Check = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<string> Verdict = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int FirstSlot, FirstTag, SecondSlot, SecondTag;
    }

    public static void Register(Runner runner)
    {
        bool noIncremental = !TestServer.KernelAtLeast(6, 12);

        runner.Test("tags: incremental: a buffer handed back after its life does not reach the next life in its slot whose 16-bit tag is the same", () =>
        {
            Assert.Equal("intact", LateReturnIntoTheNextLife(wrap: true));
        }, skip: noIncremental, timeoutMs: 60_000);

        runner.Test("tags: incremental: control: the same late return, with the next life's tag another, is dropped", () =>
        {
            Assert.Equal("intact", LateReturnIntoTheNextLife(wrap: false));
        }, skip: noIncremental, timeoutMs: 60_000);
    }

    private static string LateReturnIntoTheNextLife(bool wrap)
    {
        var rig = new Rig();
        (int port, Reactor reactor, _) = TestServer.StartConfigured((_, conn) => Handle(conn, rig), new ServerConfig
        {
            Incremental = new IncrementalOptions { MaxConnections = 4, RecvSlots = 4, RecvBufferSize = BufferBytes },
            Tcp = new TcpOptions { PoolMax = 1, RecvQueueEntries = 16, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        });
        Thread.Sleep(150);   // the harness's listen probe is recycled into the pool first

        // The first life takes four one-byte deliveries into its ring's first buffer, keeps them, and lets go.
        using (Socket first = Connect(port))
        {
            foreach (byte b in "1234"u8.ToArray())
            {
                first.Send([b]);
                Thread.Sleep(20);   // apart, so each is a slice of its own
            }
            Assert.True(rig.FirstDone.Task.Wait(GraceMs), "the first life never let go");
        }
        Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, GraceMs), "the first life was never recycled");

        if (wrap)
        {
            Moves.On(reactor, () => TcpGenerationOf(reactor) = rig.FirstTag + ushort.MaxValue);   // the next tag: FirstTag + 65536
        }

        // The next life, on the same object and in the same slot, fills its ring's first buffer and holds it.
        using Socket second = Connect(port);
        second.Send(Enumerable.Repeat((byte)'A', BufferBytes).ToArray());
        Assert.True(rig.SecondHolding.Task.Wait(GraceMs), "the second life never got its first buffer");
        TcpConnection[] lives = rig.Lives.ToArray();
        Assert.True(lives.Length == 2 && ReferenceEquals(lives[0], lives[1]) && rig.SecondSlot == rig.FirstSlot,
            "control: the two lives were not one pooled object in one slot");
        Assert.True(((ushort)rig.SecondTag == (ushort)rig.FirstTag) == wrap,
            $"control: tags {rig.FirstTag} and {rig.SecondTag}, with the wrap {(wrap ? "made" : "not made")}");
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
        RecvSnapshot snapshot = await conn.ReadAsync();
        var held = new List<SpscRecvRing.Item>();
        long bytes = Take(conn, snapshot, held);
        if (bytes == 0)
        {
            conn.DecRef();   // the harness's listen probe
            return;
        }

        rig.Lives.Enqueue(conn);
        bool first = rig.Lives.Count == 1;
        if (first)
        {
            rig.FirstSlot = Moves.SlotOf(conn);
            rig.FirstTag = Moves.TagGenOf(conn);
        }
        else
        {
            rig.SecondSlot = Moves.SlotOf(conn);
            rig.SecondTag = Moves.TagGenOf(conn);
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

    private static Socket Connect(int port)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
            ReceiveTimeout = GraceMs,
            SendTimeout = GraceMs,
        };
        socket.Connect(IPAddress.Loopback, port);
        return socket;
    }
}
