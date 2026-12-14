using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A recv buffer handed back late, on a live server. A shared ring's buffer is the reactor's, whichever life it came in:
/// handed back after that life, it goes back to the ring once, and what the object's next life holds stays its own. In
/// incremental mode, handed back while its object waits in the pool, between lives (#714), it went the shared ring's way,
/// as the recycle had cleared the object's IncrementalMode: it must reach the tag check instead, which drops it. Handed back once the object serves its next life, with another tag, it is
/// dropped too. (A next life 65,536 connections on has the same 16 bits, and the late buffer counts for it: an accepted
/// risk, #668, as a handler hands every buffer back before it ends.)
/// </summary>
internal static class PooledReturnTests
{
    private const int GraceMs = 4_000;
    private const int BufferBytes = 1024;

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
        public int FirstSlot, FirstTag, SecondSlot, SecondTag;
    }

    public static void Register(Runner runner)
    {
        bool noIncremental = !TestServer.KernelAtLeast(6, 12);

        foreach (bool memories in new[] { false, true })
        {
            runner.Test($"tags: incremental: a buffer handed back after its life, into the next life in its slot, is dropped ({(memories ? "ReturnBuffers" : "ReturnBuffer")})", () =>
            {
                Assert.Equal("intact", LateReturnIntoTheNextLife(memories));
            }, skip: noIncremental, timeoutMs: 60_000);
        }

        runner.Test("tags: incremental: buffers handed back on the reactor's thread while their object waits in the pool are dropped, not thrown, and its next life is served", () =>
        {
            Assert.Equal("dropped, intact", LateReturnBetweenLives(onReactor: true, count: 4));
        }, skip: noIncremental, timeoutMs: 60_000);

        runner.Test("tags: incremental: 70,000 buffers handed back from another thread while their object waits in the pool are dropped, none queued for a shared ring, and its next life is served", () =>
        {
            Assert.Equal("dropped, intact", LateReturnBetweenLives(onReactor: false, count: 70_000));
        }, skip: noIncremental, timeoutMs: 60_000);

        foreach (bool memories in new[] { false, true })
        {
            string how = memories ? "ReturnBuffers" : "ReturnBuffer";
            runner.Test($"late return: shared ring: a buffer handed back from another thread after its connection's life goes back to the ring once ({how})", () =>
                SharedReturnGoesBackOnce(memories));
            runner.Test($"late return: shared ring: a buffer handed back from another thread after its connection's life leaves the next life's alone ({how})", () =>
                SharedReturnLeavesTheNextLifeAlone(memories));
        }
    }

    // The first life keeps a buffer and ends, and it is handed back once the object serves its next life. Then as many
    // connections as the ring has buffers hold one each: the ring has none too few, nor one twice.
    private static void SharedReturnGoesBackOnce(bool memories)
    {
        const int Buffers = 4;
        (TcpConnection Conn, SpscRecvRing.Item Item)? kept = null;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holding = new ConcurrentDictionary<TcpConnection, int>();
        using var fleet = new MoveFleet(1, async conn =>
        {
            while (true)
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
                {
                    if (kept is null)
                    {
                        kept = (conn, item);
                        return;
                    }
                    holding.AddOrUpdate(conn, 1, (_, n) => n + 1);
                    await gate.Task;   // holding it
                    conn.Write(item.AsSpan());
                    conn.ReturnBuffer(in item);
                    await conn.FlushAsync();
                }
                if (snapshot.IsClosed)
                {
                    return;
                }
            }
        }, MoveFleet.Shared(new TcpOptions { PoolMax = 64 }) with { RecvSlots = Buffers, RecvBufferSize = 64 });
        (Socket client, _) = fleet.Connect();
        client.Send("kept"u8);
        Assert.True(SpinWait.SpinUntil(() => kept is not null, 5_000), "nothing was received");
        client.Dispose();
        MoveFleet.AwaitLive(fleet.A, 0);
        (_, TcpConnection next) = fleet.Connect();
        Assert.True(ReferenceEquals(next, kept!.Value.Conn), "this is another connection's object");

        HandBackFromAnotherThread(next, kept.Value.Item, memories);

        var clients = new List<(Socket Client, string Message)>();
        for (int i = 0; i < Buffers; i++)
        {
            (Socket holder, TcpConnection conn) = fleet.Connect();
            string message = $"message {i} of its own";
            holder.Send(Encoding.ASCII.GetBytes(message));
            Assert.True(SpinWait.SpinUntil(() => holding.TryGetValue(conn, out int n) && n == 1, 5_000), $"no buffer for client {i}");
            clients.Add((holder, message));
        }
        gate.SetResult();
        foreach ((Socket holder, string message) in clients)
        {
            Assert.Equal(message, MoveFleet.Receive(holder, message.Length));
        }
    }

    // The first life keeps a buffer and ends; the object's next life holds its first buffer to its end, and echoes through
    // every other one the ring has, over and over, after the late one is handed back.
    private static void SharedReturnLeavesTheNextLifeAlone(bool memories)
    {
        (TcpConnection Conn, SpscRecvRing.Item Item)? kept = null;
        SpscRecvRing.Item? held = null;
        using var fleet = new MoveFleet(1, async conn =>
        {
            bool first = kept is null;
            while (true)
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
                {
                    if (first)
                    {
                        kept = (conn, item);   // the test hands it back, once this life is over
                        return;
                    }
                    if (held is null)
                    {
                        held = item;   // this life holds it to its end
                        continue;
                    }
                    conn.Write(item.AsSpan());
                    conn.ReturnBuffer(in item);
                }
                await conn.FlushAsync();
                if (snapshot.IsClosed)
                {
                    return;
                }
            }
        }, MoveFleet.Shared() with { RecvSlots = 4, RecvBufferSize = 64 });
        (Socket client, _) = fleet.Connect();
        client.Send("kept"u8);
        Assert.True(SpinWait.SpinUntil(() => kept is not null, 5_000), "nothing was received");
        client.Dispose();
        MoveFleet.AwaitLive(fleet.A, 0);

        (client, TcpConnection next) = fleet.Connect();
        Assert.True(ReferenceEquals(next, kept!.Value.Conn), "this is another connection's object");
        string mine = new('h', 40);
        client.Send(Encoding.ASCII.GetBytes(mine));
        Assert.True(SpinWait.SpinUntil(() => held is not null, 5_000), "nothing was received");

        HandBackFromAnotherThread(next, kept.Value.Item, memories);

        for (int i = 0; i < 16; i++)
        {
            string message = $"{i:D2}" + new string((char)('a' + i), 58);
            client.Send(Encoding.ASCII.GetBytes(message));
            Assert.Equal(message, MoveFleet.Receive(client, message.Length));
        }
        Assert.Equal(mine, Encoding.ASCII.GetString(held!.Value.AsSpan()));
        next.ReturnBuffer(held.Value);
    }

    // As a handler that let go before handing back does.
    private static void HandBackFromAnotherThread(TcpConnection conn, SpscRecvRing.Item item, bool memories)
    {
        var returning = new Thread(() =>
        {
            if (memories)
            {
                conn.ReturnBuffers([item.AsMemoryManager()]);
            }
            else
            {
                conn.ReturnBuffer(in item);
            }
        });
        returning.Start();
        returning.Join();
    }

    private static string LateReturnIntoTheNextLife(bool memories)
    {
        var rig = new Rig();
        (int port, Reactor reactor) = Start(rig);
        FirstLifeLetsGo(port, reactor, rig);

        // The next life, on the same object and in the same slot, fills its ring's first buffer and holds it.
        using Socket second = Connect(port, rig);
        second.Send(Enumerable.Repeat((byte)'A', BufferBytes).ToArray());
        Assert.True(rig.SecondHolding.Task.Wait(GraceMs), "the second life never got its first buffer");
        TcpConnection[] lives = rig.Lives.ToArray();
        Assert.True(lives.Length == 2 && ReferenceEquals(lives[0], lives[1]) && rig.SecondSlot == rig.FirstSlot,
            "control: the two lives were not one pooled object in one slot");
        int was = rig.FirstTag, now = rig.SecondTag;
        Assert.True((ushort)now != (ushort)was,
            $"control: tags {was} and {now} have the same low 16 bits");
        bool full = false;
        Moves.On(lives[1].Reactor, () => full = KernelDoneOf(lives[1])![0]);
        Assert.True(full, "control: the second life's first buffer is not full");

        // Late: the first life's slices go back now, from this thread, as a handler that let go before handing back does,
        // one by one or as the memories a snapshot gave.
        if (memories)
        {
            lives[0].ReturnBuffers(rig.FirstHeld.Select(item => item.AsMemoryManager()).ToArray());
        }
        else
        {
            foreach (SpscRecvRing.Item item in rig.FirstHeld)
            {
                lives[0].ReturnBuffer(in item);
            }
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

    // #714: the first life's slices come back while its object waits in the pool, before the next life takes it. On the
    // reactor's thread, a hand-back routed by the object's cleared IncrementalMode wrote through a shared ring an
    // incremental reactor doesn't have and threw; from another thread it queued for that ring, which no pass drains, and
    // past 16,384 queued the next one waited until the reactor stopped. From another thread here: 70,000 of them.
    private static string LateReturnBetweenLives(bool onReactor, int count)
    {
        var rig = new Rig();
        (int port, Reactor reactor) = Start(rig);
        FirstLifeLetsGo(port, reactor, rig);
        TcpConnection pooled = rig.Lives.ToArray()[0];

        string handedBack = "dropped";
        Exception? thrown = null;
        void HandBackAll()
        {
            try
            {
                for (int i = 0; i < count; i++)
                {
                    SpscRecvRing.Item item = rig.FirstHeld[i % rig.FirstHeld.Count];   // each slice it kept, again and again
                    pooled.ReturnBuffer(in item);
                }
            }
            catch (Exception e)
            {
                thrown = e;
            }
        }

        if (onReactor)
        {
            Moves.On(reactor, HandBackAll);
        }
        else
        {
            var giver = new Thread(HandBackAll) { IsBackground = true, Name = "late-hand-backs" };
            giver.Start();
            if (!giver.Join(10_000))
            {
                return "the hand-backs from another thread still wait after 10 s";
            }
        }
        if (thrown is not null)
        {
            return $"the hand-back threw {thrown.GetType().Name}: {thrown.Message}";
        }

        int stranded = 0;
        Moves.On(reactor, () => stranded = DrainSharedReturnQueue(reactor));
        if (stranded > 0)
        {
            handedBack = $"{stranded} left in the shared ring's return queue, which this reactor never drains";
        }

        // The object's next life fills buffer 0 and holds it, and what it holds stays its own.
        using Socket second = Connect(port, rig);
        second.Send(Enumerable.Repeat((byte)'A', BufferBytes).ToArray());
        Assert.True(rig.SecondHolding.Task.Wait(GraceMs), "the second life never got its first buffer");
        TcpConnection[] lives = rig.Lives.ToArray();
        Assert.True(lives.Length == 2 && ReferenceEquals(lives[0], lives[1]), "control: the two lives were not one pooled object");
        for (int i = 0; i < 4; i++)
        {
            second.Send(Enumerable.Repeat((byte)'B', BufferBytes).ToArray());
            Thread.Sleep(10);
        }
        Thread.Sleep(100);

        rig.Check.SetResult();
        Assert.True(rig.Verdict.Task.Wait(GraceMs), "the second life never looked at what it holds");
        return $"{handedBack}, {rig.Verdict.Task.Result}";
    }

    // One reactor, whose pool holds one object.
    private static (int Port, Reactor Reactor) Start(Rig rig)
    {
        var config = new ServerConfig
        {
            Udp = null,
            Incremental = new IncrementalOptions { MaxConnections = 4, RecvSlots = 4, RecvBufferSize = BufferBytes },
            Tcp = new TcpOptions { PoolMax = 1, RecvQueueEntries = 16, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        };

        (int port, Reactor reactor, _) = TestServer.StartConfigured(conn => Handle(conn, rig), config);

        // The harness's listen probe goes into the pool first, so both lives take its object.
        Assert.True(SpinWait.SpinUntil(() => PoolOf(reactor).Count == 1, GraceMs), "the listen probe's connection never reached the pool");
        while (rig.Accepted.TryTake(out _))
        {
        }
        return (port, reactor);
    }

    // The first life takes four one-byte deliveries into its ring's first buffer, keeps them, and lets go; its peer leaves.
    private static void FirstLifeLetsGo(int port, Reactor reactor, Rig rig)
    {
        using (Socket first = Connect(port, rig))
        {
            foreach (byte b in "1234"u8.ToArray())
            {
                first.Send([b]);
                Thread.Sleep(20);   // apart, so each is a slice of its own
            }
            Assert.True(rig.FirstDone.Task.Wait(GraceMs), "the first life never let go");
        }
        Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, GraceMs), "the first life was never recycled");
    }

    // On the reactor's thread: what sits in the shared ring's return queue, which an incremental reactor's loop never
    // drains. Mpsc is internal to ioxide, so by reflection.
    private static int DrainSharedReturnQueue(Reactor reactor)
    {
        object queue = typeof(Reactor).GetField("_returnQ", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(reactor)!;
        MethodInfo tryDequeue = queue.GetType().GetMethod("TryDequeue")!;
        object?[] args = [null];
        int count = 0;
        while ((bool)tryDequeue.Invoke(queue, args)!)
        {
            count++;
        }
        return count;
    }

    private static async Task Handle(TcpConnection conn, Rig rig)
    {
        rig.Accepted.Add(conn);
        RecvSnapshot snapshot = await conn.ReadAsync();
        var held = new List<SpscRecvRing.Item>();
        long bytes = Take(conn, snapshot, held);
        if (bytes == 0)
        {
            return;
        }

        rig.Lives.Enqueue(conn);
        bool first = rig.Lives.Count == 1;
        if (first)
        {
            rig.FirstSlot = Moves.SlotOf(conn);
            rig.FirstTag = Moves.GenerationOf(conn);
        }
        else
        {
            rig.SecondSlot = Moves.SlotOf(conn);
            rig.SecondTag = Moves.GenerationOf(conn);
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
                rig.FirstDone.SetResult();   // the handler ends: the reactor lets the connection go behind it
            }
            else
            {
                foreach (SpscRecvRing.Item item in held)
                {
                    conn.ReturnBuffer(in item);
                }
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

    // A client, once the reactor has accepted its connection.
    private static Socket Connect(int port, Rig rig)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
            ReceiveTimeout = GraceMs,
            SendTimeout = GraceMs,
        };
        socket.Connect(IPAddress.Loopback, port);
        Assert.True(rig.Accepted.TryTake(out _, GraceMs), "the connection was never accepted");
        return socket;
    }
}
