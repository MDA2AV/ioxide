using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A recv buffer handed back while its object waits in the pool, between lives, in incremental mode (#714): the recycle
/// clears the connection's own IncrementalMode, and the hand-back must still reach the reactor's tag check, which drops it,
/// not a shared ring an incremental reactor doesn't have. The slot's next tenant, another object, has another tag. (One
/// 65,536 connections on has the same low 16 bits, and a buffer handed back then counts for it: an accepted risk, #668,
/// as a handler hands every buffer back before it ends.) Made on a reactor that never runs, with the connection's ring
/// and slab in plain memory.
/// </summary>
internal static unsafe class LateReturnTests
{
    private const int Entries = 4;

    public static void Register(Runner runner)
    {
        foreach (bool movable in new[] { false, true })
        {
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

        // The slot's next tenant, another object, with another tag.
        var tenant = new TcpConnection(reactor, -1, 64, 8);
        StartLife(reactor, tenant);
        Assert.True(tenant.Slot == slot && (ushort)tenant.TagGen != (ushort)tag,
            $"control: the tenant is in slot {tenant.Slot}, not {slot}, or its tag {tenant.TagGen} has {tag}'s low 16 bits");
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
        return reactor;
    }

    // As Recycle ends a life, but for the kernel: out of the table, its slot free, and the object cleared for its next one.
    private static void EndLife(Reactor reactor, TcpConnection conn)
    {
        Untrack(reactor, conn);
        FreeSlotsOf(reactor).Push(conn.Slot);
        conn.Clear();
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

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_reactorThreadId")]
    private static extern ref int ThreadOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_returnQ")]
    private static extern ref Mpsc<ushort> ReturnQOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainReturnQIncremental")]
    private static extern void DrainReturnQIncremental(Reactor reactor);
}
