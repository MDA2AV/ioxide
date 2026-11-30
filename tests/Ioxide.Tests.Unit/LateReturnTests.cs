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
/// that can move has of its life 65,536 lives later. Handed back before the later life's own slice or after it, and with
/// numbers past 2^31. And handed back while the object waits in the pool, between lives (#714), where the connection's own
/// IncrementalMode is cleared: it must still reach the tag check, not a shared ring an incremental reactor doesn't have.
/// Here those connections and lives are made by setting the counts, on a reactor that never runs, with the connection's
/// ring and slab in plain memory.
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

            foreach (bool queued in new[] { false, true })
            {
                string how = $"{(movable ? "Rebalance" : "no Rebalance")}, {(queued ? "from another thread" : "on the reactor's thread")}";
                runner.Test($"incremental: a buffer handed back after its life, behind the next life's own, counts for nothing, so the buffer's next fill goes back with its last slice ({how})",
                    () => OwnFirstThenLate(movable, queued));
                runner.Test($"incremental: a {(movable ? "life" : "tag")} past 2^31 is carried whole, and a buffer handed back from the one 65,536 before it is dropped ({how})",
                    () => PastTheSignBit(movable, queued));
            }

            foreach (bool memories in new[] { false, true })
            {
                foreach (bool queued in new[] { false, true })
                {
                    string how = $"{(movable ? "Rebalance" : "no Rebalance")}, {(memories ? "ReturnBuffers" : "ReturnBuffer")}, "
                                 + $"{(queued ? "from another thread" : "on the reactor's thread")}";
                    runner.Test($"incremental: a buffer handed back while its object waits in the pool reaches the tag check, which drops it: nothing thrown, nothing on the shared ring's queue ({how})",
                        () => BetweenLives(movable, memories, queued));
                }
            }
        }
    }

    private static void LateReturn(bool movable, bool memories, bool queued)
    {
        Reactor reactor = NewReactor(movable);
        var conn = new TcpConnection(reactor, -1, 64, 8);

        // The first life receives a slice of buffer 0, which its handler takes.
        StartLife(reactor, conn);
        Assert.True(conn.Movable == movable, $"control: a connection {(movable ? "with" : "without")} Rebalance {(movable ? "can't" : "can")} move");
        int slot = conn.Slot, tag = conn.TagGen, life = conn.Generation;
        SpscRecvRing.Item late = Receive(conn);

        // It ends with the slice still out, as a handler that let go before handing it back leaves it.
        EndLife(reactor, conn);
        Wrap(reactor, conn, movable, tag, life);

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

    // The other order: the next life hands its own slice back first, which sends full buffer 0 to the kernel, and the late
    // one comes after. Counted, it took buffer 0's count below nothing, so the buffer's next fill went back to the kernel with
    // the first of its two slices, while the handler still held the second.
    private static void OwnFirstThenLate(bool movable, bool queued)
    {
        Reactor reactor = NewReactor(movable);
        var conn = new TcpConnection(reactor, -1, 64, 8);
        StartLife(reactor, conn);
        int tag = conn.TagGen, life = conn.Generation;
        SpscRecvRing.Item late = Receive(conn);
        EndLife(reactor, conn);
        Wrap(reactor, conn, movable, tag, life);

        StartLife(reactor, conn);
        SpscRecvRing.Item own = Receive(conn);
        conn.KernelDone![0] = true;
        ushort tail = TailOf(conn);
        HandBack(reactor, conn, own, memories: false, queued);
        Assert.True(conn.RefCount![0] == 0 && !conn.KernelDone[0] && TailOf(conn) == (ushort)(tail + 1), "control: the life's own buffer did not go back");

        HandBack(reactor, conn, late, memories: false, queued);
        Assert.True(conn.RefCount[0] == 0, $"a buffer of the life before counted for this one, after its own went back: buffer 0 is held {conn.RefCount[0]} times");

        // Buffer 0 fills again, in two slices: the handler hands the first back and holds the second.
        SpscRecvRing.Item first = Receive(conn);
        SpscRecvRing.Item second = Receive(conn);
        conn.KernelDone[0] = true;
        tail = TailOf(conn);
        HandBack(reactor, conn, first, memories: false, queued);
        Assert.True(conn.RefCount[0] == 1 && conn.KernelDone[0] && TailOf(conn) == tail,
            $"buffer 0 went back to the kernel with a slice still held: held {conn.RefCount[0]} times, full {conn.KernelDone[0]}, "
            + $"and went back {(ushort)(TailOf(conn) - tail)} times");
        HandBack(reactor, conn, second, memories: false, queued);
        Assert.True(conn.RefCount[0] == 0 && !conn.KernelDone[0] && TailOf(conn) == (ushort)(tail + 1),
            "control: buffer 0 did not go back with its last slice");

        conn.Dispose();
    }

    // A tag, or a life, past 2^31: int.MaxValue, and 65,536 on from it a negative number with the same low 16 bits. The
    // stamp and the item carry it whole, so the late slice is dropped and the life's own goes back.
    private static void PastTheSignBit(bool movable, bool queued)
    {
        Reactor reactor = NewReactor(movable);
        var conn = new TcpConnection(reactor, -1, 64, 8);
        if (movable)
        {
            GenerationOf(conn) = int.MaxValue;   // the first life's number is the last positive one
        }
        else
        {
            TcpGenerationOf(reactor) = int.MaxValue - 1;   // the next tag is the last positive one
        }

        StartLife(reactor, conn);
        int tag = conn.TagGen, life = conn.Generation;
        Assert.True((movable ? life : tag) == int.MaxValue, $"control: the first life's {(movable ? "life" : "tag")} is not int.MaxValue");
        SpscRecvRing.Item late = Receive(conn);
        EndLife(reactor, conn);
        Wrap(reactor, conn, movable, tag, life);

        StartLife(reactor, conn);
        int was = movable ? life : tag, now = movable ? conn.Generation : conn.TagGen;
        Assert.True(now < 0 && (ushort)now == (ushort)was, $"control: the next life's {now} is not negative with {was}'s low 16 bits");
        SpscRecvRing.Item own = Receive(conn);
        Assert.True(conn.Stamp == now && own.Gen == now, $"the stamp is {conn.Stamp} and the item carries {own.Gen}, not {now}");
        conn.KernelDone![0] = true;
        ushort tail = TailOf(conn);

        HandBack(reactor, conn, late, memories: false, queued);
        Assert.True(conn.RefCount![0] == 1 && conn.KernelDone[0] && TailOf(conn) == tail,
            $"a buffer of the life before counted for the one past 2^31: held {conn.RefCount[0]} times, full {conn.KernelDone[0]}");

        HandBack(reactor, conn, own, memories: false, queued);
        Assert.True(conn.RefCount[0] == 0 && !conn.KernelDone[0] && TailOf(conn) == (ushort)(tail + 1),
            $"the life's own slice, stamped {now}, did not take buffer 0 back: held {conn.RefCount[0]} times, full {conn.KernelDone[0]}");

        conn.Dispose();
    }

    // #714: the late slice comes back while its object waits in the pool, between lives, where Clear has set the object's
    // IncrementalMode false. Another object holds the slot by then, 65,536 connections on, with buffer 0 of its own ring
    // full and a slice of it held. Routed by that flag, the slice went the shared ring's way: on the reactor's thread a write
    // through a ring an incremental reactor doesn't have threw NullReferenceException, and from another thread it waited in
    // a queue such a reactor never drains. Routed by the reactor's mode it reaches the tag check, which drops it.
    private static void BetweenLives(bool movable, bool memories, bool queued)
    {
        Reactor reactor = NewReactor(movable);
        var conn = new TcpConnection(reactor, -1, 64, 8);
        StartLife(reactor, conn);
        int slot = conn.Slot, tag = conn.TagGen;
        SpscRecvRing.Item late = Receive(conn);
        EndLife(reactor, conn);
        Assert.True(!conn.IncrementalMode, "control: an object between lives is in incremental mode");

        // The slot's next tenant, another object, 65,536 connections on.
        Wrap(reactor, conn, movable: false, tag, life: 0);
        var tenant = new TcpConnection(reactor, -1, 64, 8);
        StartLife(reactor, tenant);
        Assert.True(tenant.Slot == slot && (ushort)tenant.TagGen == (ushort)tag && tenant.TagGen != tag,
            $"control: the tenant is in slot {tenant.Slot}, not {slot}, or its tag {tenant.TagGen} is not {tag}'s 65,536 on");
        SpscRecvRing.Item own = Receive(tenant);
        tenant.KernelDone![0] = true;
        ushort tail = TailOf(tenant);

        try
        {
            HandBack(reactor, conn, late, memories, queued);
        }
        catch (Exception e)
        {
            throw new Exception($"the hand-back threw {e.GetType().Name}: {e.Message}");
        }
        int stranded = 0;
        while (ReturnQOf(reactor).TryDequeue(out ushort _))
        {
            stranded++;
        }
        Assert.True(stranded == 0, $"the hand-back left {stranded} in the shared ring's return queue, which an incremental reactor never drains");
        Assert.True(tenant.RefCount![0] == 1 && tenant.KernelDone[0] && TailOf(tenant) == tail,
            $"a buffer of the life before counted for the slot's tenant: buffer 0 is held {tenant.RefCount[0]} times, full {tenant.KernelDone[0]}");

        // The tenant's own slice goes back, and with it buffer 0.
        HandBack(reactor, tenant, own, memories, queued);
        Assert.True(tenant.RefCount[0] == 0 && !tenant.KernelDone[0] && TailOf(tenant) == (ushort)(tail + 1),
            "control: the tenant's own buffer did not go back");

        conn.Dispose();
        tenant.Dispose();
    }

    // Every tag past 16 bits from the first on, unless a test sets its own: an on-time hand-back has to carry the whole of
    // it to the reactor, with Rebalance as without.
    private static Reactor NewReactor(bool movable)
    {
        var reactor = new Reactor(0, new ServerConfig
        {
            ReactorCount = 2, Udp = null,
            Tcp = new TcpOptions { Rebalance = movable },
            Incremental = new IncrementalOptions { MaxConnections = 4, RecvSlots = Entries, RecvBufferSize = 64 },
        });
        InitIncremental(reactor);
        JoinFleet(reactor);   // only with Rebalance: a fleet's connections can move, and stamp their life
        TcpGenerationOf(reactor) = ushort.MaxValue;
        return reactor;
    }

    // As Recycle ends a life, but for the kernel: out of the table, its slot free, and the object cleared for its next one.
    private static void EndLife(Reactor reactor, TcpConnection conn)
    {
        Untrack(reactor, conn);
        FreeSlotsOf(reactor).Push(conn.Slot);
        conn.Clear();
    }

    // 65,536 on: the next tag, or the object's next life, has the same low 16 bits as the ones given.
    private static void Wrap(Reactor reactor, TcpConnection conn, bool movable, int tag, int life)
    {
        if (movable)
        {
            GenerationOf(conn) = unchecked(life + 65_536);
        }
        else
        {
            TcpGenerationOf(reactor) = unchecked(tag + ushort.MaxValue);
        }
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
        if (conn.BufSlab == null)
        {
            // So a slice points where a real one does, at a heap address. Dispose frees it.
            conn.BufSlab = (byte*)NativeMemory.AlignedAlloc(Entries * 64, 64);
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
        Assert.True(conn.Complete(1, 0, hasBuffer: true, ptr: conn.BufSlab), "the queue is full");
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

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_returnQ")]
    private static extern ref Mpsc<ushort> ReturnQOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainReturnQIncremental")]
    private static extern void DrainReturnQIncremental(Reactor reactor);
}
