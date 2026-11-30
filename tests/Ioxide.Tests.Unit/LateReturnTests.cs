using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A recv buffer handed back after its connection's life, in incremental mode (#668): it counts for no later life, however
/// many connections the reactor has taken since or lives the object has had. A completion's tag has room for 16 bits of
/// the tag's generation, enough for what is stale for a pass at most; a buffer can come back any time, by when the slot's
/// tenant 65,536 connections later - the same object, once the pool is small - has the same low 16 bits, as a connection
/// that can move has of its life 65,536 lives later. Here those connections and lives are made by setting the counts, on
/// a reactor that never runs, with the connection's ring in plain memory.
/// </summary>
internal static unsafe class LateReturnTests
{
    private const int Entries = 4;

    public static void Register(Runner runner)
    {
        foreach (bool movable in new[] { false, true })
        {
            string later = movable ? "65,536 lives of the object on (Rebalance)" : "65,536 connections on, in its slot";
            foreach (bool memories in new[] { false, true })
            {
                foreach (bool queued in new[] { false, true })
                {
                    string how = $"{(memories ? "ReturnBuffers" : "ReturnBuffer")}, {(queued ? "from another thread" : "on the reactor's thread")}";
                    runner.Test($"incremental: a buffer handed back after its life counts for no life {later}, and that life's own does ({how})",
                        () => LateReturn(movable, memories, queued));
                }
            }
        }
    }

    private static void LateReturn(bool movable, bool memories, bool queued)
    {
        var reactor = new Reactor(0, new ServerConfig
        {
            ReactorCount = 2, Udp = null,
            Tcp = new TcpOptions { Rebalance = movable },
            Incremental = new IncrementalOptions { MaxConnections = 4, RecvSlots = Entries, RecvBufferSize = 64 },
        });
        InitIncremental(reactor);
        JoinFleet(reactor);   // only with Rebalance: a fleet's connections can move, and stamp their life
        var conn = new TcpConnection(reactor, -1, 64, 8);

        // The first life receives a slice of buffer 0, which its handler takes.
        StartLife(reactor, conn);
        Assert.True(conn.Movable == movable, $"control: a connection {(movable ? "with" : "without")} Rebalance {(movable ? "can't" : "can")} move");
        int slot = conn.Slot, tag = conn.TagGen, life = conn.Generation;
        SpscRecvRing.Item late = Receive(conn);

        // It ends with the slice still out, as a handler that let go before handing it back leaves it.
        Untrack(reactor, conn);
        FreeSlotsOf(reactor).Push(conn.Slot);
        conn.Clear();

        // 65,536 on: the next tag, or the object's next life, has the same low 16 bits.
        if (movable)
        {
            GenerationOf(conn) = life + 65_536;
        }
        else
        {
            TcpGenerationOf(reactor) = tag + ushort.MaxValue;
        }

        // The next life, on the same object in the same slot: buffer 0 is full, and its handler holds a slice of it.
        StartLife(reactor, conn);
        int was = movable ? life : tag, now = movable ? conn.Generation : conn.TagGen;
        Assert.True(conn.Slot == slot && (ushort)now == (ushort)was && now != was,
            $"control: the next life is in slot {conn.Slot}, not {slot}, or its {(movable ? "life" : "tag")} {now} is not {was}'s 65,536 on");
        SpscRecvRing.Item own = Receive(conn);
        conn.KernelDone![0] = true;
        ushort tail = TailOf(conn);

        HandBack(reactor, conn, late, memories, queued);
        Assert.True(conn.RefCount![0] == 1 && conn.KernelDone[0] && TailOf(conn) == tail,
            $"a buffer of the life before counted for this one: buffer 0 is held {conn.RefCount[0]} times, full {conn.KernelDone[0]}, "
            + $"and went back to the kernel {(ushort)(TailOf(conn) - tail)} times");

        // The life's own slice goes back, and with it buffer 0.
        HandBack(reactor, conn, own, memories, queued);
        Assert.True(conn.RefCount[0] == 0 && !conn.KernelDone[0] && TailOf(conn) == (ushort)(tail + 1),
            "control: the life's own buffer did not go back");

        conn.Dispose();
    }

    // As an accept leaves a connection: tracked, and with its ring as SetupConnectionBufRing sets it up, but for the kernel.
    private static void StartLife(Reactor reactor, TcpConnection conn)
    {
        conn.InitRefs();
        Track(reactor, conn);
        if (conn.BufRing == null)
        {
            conn.BufRing = (byte*)NativeMemory.AlignedAlloc(Entries * 16, 64);   // Dispose frees it
        }
        NativeMemory.Clear(conn.BufRing, Entries * 16);
        conn.BufRingMask = Entries - 1;
        conn.CumOffset ??= new int[Entries];
        conn.RefCount ??= new int[Entries];
        conn.KernelDone ??= new bool[Entries];
        Array.Clear(conn.CumOffset);
        Array.Clear(conn.RefCount);
        Array.Clear(conn.KernelDone);
        conn.IncrementalMode = true;
    }

    // A slice of buffer 0, counted as the reactor counts it, and taken by the handler.
    private static SpscRecvRing.Item Receive(TcpConnection conn)
    {
        Assert.True(conn.Complete(1, 0, hasBuffer: true, ptr: null), "the queue is full");
        conn.RefCount![0]++;
        ValueTask<RecvSnapshot> read = conn.ReadAsync();
        Assert.True(read.IsCompleted, "the read waits");
        Assert.True(conn.TryGetItem(read.Result, out SpscRecvRing.Item item), "nothing was received");
        return item;
    }

    // On the reactor's thread, or from another: then it waits in the queue for the reactor's next pass, which drains it.
    private static void HandBack(Reactor reactor, TcpConnection conn, SpscRecvRing.Item item, bool memories, bool queued)
    {
        ThreadOf(reactor) = queued ? -1 : Environment.CurrentManagedThreadId;
        if (memories)
        {
            conn.ReturnBuffers([item.AsMemoryManager()]);
        }
        else
        {
            conn.ReturnBuffer(in item);
        }
        ThreadOf(reactor) = Environment.CurrentManagedThreadId;
        DrainReturnQIncremental(reactor);
    }

    // The ring's tail, which the reactor moves on for each buffer it gives back to the kernel.
    private static ushort TailOf(TcpConnection conn) => *(ushort*)(conn.BufRing + 14);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "InitIncremental")]
    private static extern void InitIncremental(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "JoinFleet")]
    private static extern void JoinFleet(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Track")]
    private static extern void Track(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Untrack")]
    private static extern void Untrack(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeSlots")]
    private static extern ref Stack<int> FreeSlotsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_tcpGeneration")]
    private static extern ref int TcpGenerationOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_generation")]
    private static extern ref int GenerationOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_reactorThreadId")]
    private static extern ref int ThreadOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainReturnQIncremental")]
    private static extern void DrainReturnQIncremental(Reactor reactor);
}
