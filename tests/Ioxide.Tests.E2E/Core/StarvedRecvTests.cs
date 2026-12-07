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
/// Recvs parked on -ENOBUFS (#93) come back once there is a buffer they can use, however late their -ENOBUFS is seen.
/// A full completion queue holds a completion back for a later enter, so a waiter's -ENOBUFS can be seen after the pass
/// that restarted the others for the buffers that came back meanwhile. With one flag for "a buffer came back", that
/// pass used it up, and the late waiter stayed parked for good with buffers free. Here the late one is made by hand: its
/// -ENOBUFS taken out of the line, then dispatched after that pass. Then: as many waiters are restarted as buffers came
/// back, oldest first, a waiter restarted for buffers already taken shows the count stale, a ring per connection is
/// looked at per connection, and a tick restarts whoever waited through it with buffers free.
/// </summary>
internal static class StarvedRecvTests
{
    private const int ENOBUFS = 105;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvStarved")]
    private static extern ref List<ulong> LineOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnTcpRecvCompletionShared")]
    private static extern void RecvCompletedShared(Reactor reactor, int slot, ushort gen, int res, uint flags);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnTcpRecvCompletionIncremental")]
    private static extern void RecvCompletedIncremental(Reactor reactor, int slot, ushort gen, int res, uint flags);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "Slot")]
    private static extern ref int SlotOf(TcpConnection conn);

    // What the fix keeps.
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_returnedBuffers")]
    private static extern ref long ReturnedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_rearmedFor")]
    private static extern ref long RearmedForOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ringHeadReadable")]
    private static extern ref bool RingHeadReadableOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_starvedRingRefilled")]
    private static extern ref bool RingRefilledOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_starvedParks")]
    private static extern ref long ParksOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_starvedRestarted")]
    private static extern ref bool RestartedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "TcpSweep")]
    private static extern void TcpSweep(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ring")]
    private static extern ref Ring RingOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_sqFlags")]
    private static extern unsafe ref uint* SqFlagsOf(Ring ring);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnRecvEnded")]
    private static extern void RecvEnded(Reactor reactor, TcpConnection conn, ushort gen);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "StarvedRestartMark")]
    private static extern ref long MarkOf(TcpConnection conn);

    public static void Register(Runner runner)
    {
        RegisterLate(runner);
        RegisterShared(runner);
        RegisterOwnRings(runner);
        RegisterTick(runner);
        RegisterOverflow(runner);
        RegisterEnded(runner);
        RegisterStress(runner);
    }

    // The bug: a waiter whose -ENOBUFS is seen after the pass that used up what came back.
    private static void RegisterLate(Runner runner)
    {
        runner.Test("starved recv: shared ring: a waiter whose -ENOBUFS is seen after the pass that restarted another one is restarted too, with buffers free", () =>
        {
            using var server = new Server(SharedRing(slots: 4), Role.Hold, Role.Echo);
            Peer holder = server.Peers[0], late = server.Peers[1];
            using Socket holderClient = server.Connect(holder);
            holderClient.Send(new byte[4 * 1024]);
            holder.AwaitHeldBytes(4 * 1024);   // every buffer of the ring
            using Socket lateClient = server.Connect(late);
            lateClient.Send("ping"u8);
            server.AwaitParked(late);
            holderClient.Send("more"u8);
            server.AwaitParked(holder);

            // The late one's -ENOBUFS still on its way, out of the line. The holder's buffers come back, and the pass
            // restarts it, which takes one of them for "more".
            ulong entry = server.On(() =>
            {
                ulong taken = server.TakeOutOfLine(late);
                holder.HandBack();
                return taken;
            });
            holder.AwaitHeldBytes(4);
            server.AfterAPass();

            server.On(() => RecvCompletedShared(server.Reactor, (int)(uint)entry, (ushort)(entry >> 32), -ENOBUFS, 0));   // seen now

            Assert.Equal("ping", Receive(lateClient, 4, 3_000, "the late waiter was never restarted, with three of the ring's four buffers free"));
        });

        runner.Test("starved recv: ring per connection: a waiter whose -ENOBUFS is seen after its own buffers came back is restarted", () =>
        {
            using var server = new Server(OwnRings(slots: 4), Role.Hold, Role.Hold);
            Peer late = server.Peers[0], other = server.Peers[1];
            using Socket lateClient = server.Connect(late);
            lateClient.Send(new byte[4 * 1024]);
            late.AwaitHeldBytes(4 * 1024);   // every buffer of its ring
            lateClient.Send("more"u8);
            server.AwaitParked(late);
            using Socket otherClient = server.Connect(other);
            otherClient.Send(new byte[4 * 1024]);
            other.AwaitHeldBytes(4 * 1024);
            otherClient.Send("more"u8);
            server.AwaitParked(other);

            // Its -ENOBUFS still on its way, out of the line; its own buffers come back, and a pass runs.
            ulong entry = server.On(() =>
            {
                ulong taken = server.TakeOutOfLine(late);
                late.HandBack();
                return taken;
            });
            server.AfterAPass();

            server.On(() => RecvCompletedIncremental(server.Reactor, (int)(uint)entry, (ushort)(entry >> 32), -ENOBUFS, 0));   // seen now

            Assert.True(SpinWait.SpinUntil(() => late.HeldBytes == 4, 3_000), "the late waiter was never restarted, its own ring refilled");
        }, skip: !TestServer.KernelAtLeast(6, 12));
    }

    private static void RegisterShared(Runner runner)
    {
        runner.Test("starved recv: shared ring: what a pass leaves over restarts a waiter that parks after it, in the next pass, not at the tick", () =>
        {
            using var server = new Server(SharedRing(slots: 4), Role.Hold, Role.Echo);
            Peer holder = server.Peers[0], late = server.Peers[1];
            using Socket holderClient = server.Connect(holder);
            holderClient.Send(new byte[4 * 1024]);
            holder.AwaitHeldBytes(4 * 1024);
            using Socket lateClient = server.Connect(late);
            lateClient.Send("ping"u8);
            server.AwaitParked(late);
            holderClient.Send("more"u8);
            server.AwaitParked(holder);

            ulong entry = server.On(() =>
            {
                ulong taken = server.TakeOutOfLine(late);
                holder.HandBack();
                return taken;
            });
            holder.AwaitHeldBytes(4);
            server.AfterAPass();

            server.On(() =>
            {
                RecvCompletedShared(server.Reactor, (int)(uint)entry, (ushort)(entry >> 32), -ENOBUFS, 0);
                RestartedOf(server.Reactor) = true;   // the next tick leaves it to the loop
            });
            server.AfterAPass();
            Assert.True(!server.IsParked(late), "the pass after its late -ENOBUFS didn't restart it");
            Assert.Equal("ping", Receive(lateClient, 4, 3_000, "never answered"));
        });

        runner.Test("starved recv: shared ring: one buffer back restarts one waiter, the oldest, and the next as it comes back", () =>
        {
            using var server = new Server(SharedRing(slots: 4), Role.Hold, Role.Echo, Role.Echo, Role.Echo);
            Peer holder = server.Peers[0];
            using Socket holderClient = server.Connect(holder);
            holderClient.Send(new byte[4 * 1024]);
            holder.AwaitHeldBytes(4 * 1024);

            var clients = new List<Socket>();
            try
            {
                for (int i = 1; i <= 3; i++)
                {
                    Socket client = server.Connect(server.Peers[i]);
                    clients.Add(client);
                    client.Send(Encoding.ASCII.GetBytes($"{i}"));
                    server.AwaitParked(server.Peers[i]);   // one after another: their order in the line
                }
                long parks = server.On(() => ParksOf(server.Reactor));

                server.On(() => holder.HandBack(1));   // one buffer, which each echo hands back after it

                for (int i = 1; i <= 3; i++)
                {
                    Assert.Equal($"{i}", Receive(clients[i - 1], 1, 3_000, $"waiter {i} was never restarted"));
                }
                Assert.Equal("1 2 3", string.Join(" ", server.Served));
                Assert.Equal(parks, server.On(() => ParksOf(server.Reactor)));   // none restarted to find the buffer taken
            }
            finally
            {
                clients.ForEach(c => c.Dispose());
            }
        });

        runner.Test("starved recv: shared ring: a count of buffers that came back while nobody waited costs one round of restarts that find them taken, not one per buffer", () =>
        {
            const int Slots = 16;
            using var server = new Server(SharedRing(slots: Slots), Role.Echo, Role.Hold, Role.Echo, Role.Echo);
            Peer warm = server.Peers[0], holder = server.Peers[1];
            using Socket warmClient = server.Connect(warm);
            for (int i = 0; i < 2 * Slots; i++)
            {
                Assert.Equal("w", Exchange(warmClient, "w"));   // a full ring's worth counted, nobody waiting
            }

            using Socket holderClient = server.Connect(holder);
            holderClient.Send(new byte[Slots * 1024]);
            holder.AwaitHeldBytes(Slots * 1024);   // all taken again

            // A recv armed on an empty ring fails at once, data or not: these two park as they are accepted.
            long before = server.On(() => ParksOf(server.Reactor));
            using Socket a = server.Connect(server.Peers[2]);
            using Socket b = server.Connect(server.Peers[3]);
            server.AwaitParked(server.Peers[2]);
            server.AwaitParked(server.Peers[3]);
            a.Send("a"u8);
            b.Send("b"u8);
            for (int i = 0; i < 4; i++)
            {
                server.AfterAPass();
            }
            long parked = server.On(() => ParksOf(server.Reactor)) - before;
            Assert.True(parked <= 4, $"{parked} parks for two waiters: restarted again and again for the stale count");

            server.On(() => holder.HandBack());
            Assert.Equal("a", Receive(a, 1, 3_000, "a was never restarted"));
            Assert.Equal("b", Receive(b, 1, 3_000, "b was never restarted"));
        });
    }

    private static void RegisterOwnRings(Runner runner)
    {
        runner.Test("starved recv: ring per connection: a waiter whose own ring has a buffer as it parks is restarted in the next pass, not at the tick", () =>
        {
            using var server = new Server(OwnRings(slots: 4), Role.Hold, Role.Hold);
            Peer late = server.Peers[0], other = server.Peers[1];
            using Socket lateClient = server.Connect(late);
            lateClient.Send(new byte[4 * 1024]);
            late.AwaitHeldBytes(4 * 1024);
            lateClient.Send("more"u8);
            server.AwaitParked(late);
            using Socket otherClient = server.Connect(other);
            otherClient.Send(new byte[4 * 1024]);
            other.AwaitHeldBytes(4 * 1024);
            otherClient.Send("more"u8);
            server.AwaitParked(other);

            ulong entry = server.On(() =>
            {
                ulong taken = server.TakeOutOfLine(late);
                late.HandBack();
                return taken;
            });
            server.AfterAPass();

            server.On(() =>
            {
                RecvCompletedIncremental(server.Reactor, (int)(uint)entry, (ushort)(entry >> 32), -ENOBUFS, 0);
                RestartedOf(server.Reactor) = true;   // the next tick leaves it to the loop
            });
            server.AfterAPass();
            Assert.True(!server.IsParked(late), "the pass after its late -ENOBUFS didn't restart it");
            Assert.True(SpinWait.SpinUntil(() => late.HeldBytes == 4, 3_000), "never restarted");
            Assert.True(server.IsParked(other), "the other waiter, its ring still empty, was restarted");
        }, skip: !TestServer.KernelAtLeast(6, 12));


        runner.Test("starved recv: ring per connection: buffers coming back to another's ring restart no waiter, its own does", () =>
        {
            using var server = new Server(OwnRings(slots: 4), Role.Hold, Role.Echo);
            Peer waiter = server.Peers[0], busy = server.Peers[1];
            using Socket waiterClient = server.Connect(waiter);
            waiterClient.Send(new byte[4 * 1024]);
            waiter.AwaitHeldBytes(4 * 1024);
            waiterClient.Send("more"u8);
            server.AwaitParked(waiter);
            long parks = server.On(() => ParksOf(server.Reactor));

            using Socket busyClient = server.Connect(busy);
            string whole = new('x', 1024);
            for (int i = 0; i < 8; i++)
            {
                Assert.Equal(whole, Exchange(busyClient, whole));   // a whole buffer each, which goes back to its own ring
            }
            server.AfterAPass();
            Assert.Equal(parks, server.On(() => ParksOf(server.Reactor)));   // the waiter wasn't restarted to find its ring empty

            server.On(() =>
            {
                waiter.HandBack();
                RestartedOf(server.Reactor) = true;   // the next tick leaves it to the loop
            });
            server.AfterAPass();
            Assert.True(!server.IsParked(waiter), "the pass after its own ring was refilled didn't restart it");
            Assert.True(SpinWait.SpinUntil(() => waiter.HeldBytes == 4, 3_000), "the waiter was never restarted, its own ring refilled");
        }, skip: !TestServer.KernelAtLeast(6, 12));
    }

    // The tick, for a waiter the loop missed: here one whose late -ENOBUFS finds nothing counted left over for it.
    private static void RegisterTick(Runner runner)
    {
        runner.Test("starved recv: shared ring: a tick restarts waiters the loop missed, as many as the kernel says are free", () =>
        {
            using var server = new Server(SharedRing(slots: 4), Role.Hold, Role.Echo, Role.Echo);
            Peer holder = server.Peers[0];
            (Socket holderClient, Socket first, Socket second) = Starve(server, holder, server.Peers[1], server.Peers[2]);
            using (holderClient)
            using (first)
            using (second)
            {
                Assert.Equal("1", Receive(first, 1, 2_000, "the tick never restarted the oldest waiter"));
                Assert.Equal("2", Receive(second, 1, 2_000, "the tick never restarted the next waiter"));
                Assert.True(server.On(() => RingHeadReadableOf(server.Reactor)), "this kernel didn't tell where it is in the ring");
            }
        });

        runner.Test("starved recv: shared ring: before 6.8 a tick restarts the oldest waiter alone, and the rest once it has found a buffer", () =>
        {
            using var server = new Server(SharedRing(slots: 4), Role.Hold, Role.Hold, Role.Echo);
            Peer holder = server.Peers[0], oldest = server.Peers[1];
            server.On(() => RingHeadReadableOf(server.Reactor) = false);
            (Socket holderClient, Socket first, Socket second) = Starve(server, holder, oldest, server.Peers[2]);
            using (holderClient)
            using (first)
            using (second)
            {
                // The oldest holds what it gets, so no buffer it hands back restarts the next: only its having found one.
                oldest.AwaitHeldBytes(1);
                long found = Environment.TickCount64;
                Assert.Equal("2", Receive(second, 1, 2_000, "the next waiter was never restarted"));
                long after = Environment.TickCount64 - found;
                Assert.True(after < Reactor.TickMs / 2, $"the next waiter waited {after} ms after the oldest found a buffer: for another tick");
            }
        });

        runner.Test("starved recv: shared ring: before 6.8 a waiter a tick restarted alone, finding the ring still empty, keeps its place at the head of the line", () =>
        {
            using var server = new Server(SharedRing(slots: 4), Role.Hold, Role.Echo, Role.Echo);
            Peer holder = server.Peers[0], oldest = server.Peers[1], next = server.Peers[2];
            server.On(() => RingHeadReadableOf(server.Reactor) = false);
            using Socket holderClient = server.Connect(holder);
            holderClient.Send(new byte[4 * 1024]);
            holder.AwaitHeldBytes(4 * 1024);   // and kept: the ring stays empty
            using Socket oldestClient = server.Connect(oldest);
            using Socket nextClient = server.Connect(next);
            oldestClient.Send("1"u8);
            server.AwaitParked(oldest);
            nextClient.Send("2"u8);
            server.AwaitParked(next);
            long parks = server.On(() => ParksOf(server.Reactor));

            Assert.True(SpinWait.SpinUntil(() => server.On(() => ParksOf(server.Reactor)) > parks, 3 * Reactor.TickMs), "no tick restarted the oldest waiter");
            server.AfterAPass();
            Assert.Equal(SlotOf(oldest.Conn), server.On(() => (int)(uint)LineOf(server.Reactor)[0]));

            server.On(() => holder.HandBack());
            Assert.Equal("1", Receive(oldestClient, 1, 3_000, "the oldest waiter was never restarted"));
            Assert.Equal("2", Receive(nextClient, 1, 3_000, "the next waiter was never restarted"));
        });

        runner.Test("starved recv: ring per connection: a tick restarts a waiter the loop missed, its ring refilled", () =>
        {
            using var server = new Server(OwnRings(slots: 4), Role.Hold);
            Peer waiter = server.Peers[0];
            using Socket client = server.Connect(waiter);
            client.Send(new byte[4 * 1024]);
            waiter.AwaitHeldBytes(4 * 1024);
            client.Send("more"u8);
            server.AwaitParked(waiter);

            ulong entry = server.On(() => server.TakeOutOfLine(waiter));
            server.On(() =>
            {
                waiter.HandBack();
                RecvCompletedIncremental(server.Reactor, (int)(uint)entry, (ushort)(entry >> 32), -ENOBUFS, 0);
                RingRefilledOf(server.Reactor) = false;   // what the loop goes by, missed
            });

            Assert.True(SpinWait.SpinUntil(() => waiter.HeldBytes == 4, 2_000), "the tick never restarted the waiter");
        }, skip: !TestServer.KernelAtLeast(6, 12));
    }

    // A multishot armed while completions wait in the kernel's overflow list ends at its first, so nothing parked is
    // restarted until the list is empty, by a pass or by the tick.
    private static void RegisterOverflow(Runner runner)
    {
        runner.Test("starved recv: no waiter is restarted while completions wait in the kernel's overflow list, by a pass or the tick, and it is once the list is empty", () =>
        {
            using var server = new Server(SharedRing(slots: 4), Role.Hold, Role.Echo);
            Peer holder = server.Peers[0], waiter = server.Peers[1];
            using Socket holderClient = server.Connect(holder);
            holderClient.Send(new byte[4 * 1024]);
            holder.AwaitHeldBytes(4 * 1024);
            using Socket waiterClient = server.Connect(waiter);
            waiterClient.Send("ping"u8);
            server.AwaitParked(waiter);

            try
            {
                server.On(() =>
                {
                    Overflowed(server.Reactor, true);
                    holder.HandBack();   // buffers enough to restart the waiter
                });
                server.AfterAPass();
                Assert.True(server.IsParked(waiter), "a pass restarted the waiter with completions in the overflow list");

                server.On(() =>
                {
                    RestartedOf(server.Reactor) = false;   // so the tick rescues whoever waited through it
                    TcpSweep(server.Reactor);
                });
                server.AfterAPass();
                Assert.True(server.IsParked(waiter), "the tick restarted the waiter with completions in the overflow list");
            }
            finally
            {
                server.On(() => Overflowed(server.Reactor, false));
            }

            server.AfterAPass();
            Assert.True(!server.IsParked(waiter), "the pass after the overflow list emptied didn't restart the waiter");
            Assert.Equal("ping", Receive(waiterClient, 4, 3_000, "never answered"));
        });
    }

    // A recv a full completion queue ended had found a buffer, so its park says nothing of the ring: on the shared ring the
    // buffers handed back still restart the waiter ahead of it, and a ring per connection with a buffer the kernel can still
    // fill has it armed again, both in the next pass, not at the tick.
    private static void RegisterEnded(Runner runner)
    {
        runner.Test("starved recv: shared ring: a recv a full completion queue ended counts no buffer as taken: the waiter ahead of it is restarted in the next pass, not at the tick", () =>
        {
            using var server = new Server(SharedRing(slots: 4), Role.Hold, Role.Echo, Role.Echo);
            Peer holder = server.Peers[0], waiter = server.Peers[1], ended = server.Peers[2];
            using Socket holderClient = server.Connect(holder);
            holderClient.Send(new byte[4 * 1024]);
            holder.AwaitHeldBytes(4 * 1024);
            using Socket waiterClient = server.Connect(waiter);
            waiterClient.Send("ping"u8);
            server.AwaitParked(waiter);
            using Socket endedClient = server.Connect(ended);
            endedClient.Send("pong"u8);
            server.AwaitParked(ended);

            // Its recv restarted by a pass for every buffer counted so far, then ended by a full completion queue.
            server.On(() =>
            {
                ulong entry = server.TakeOutOfLine(ended);
                holder.HandBack();
                MarkOf(ended.Conn) = ReturnedOf(server.Reactor);
                RearmedForOf(server.Reactor) += 1;
                RecvEnded(server.Reactor, ended.Conn, (ushort)(entry >> 32));
                RestartedOf(server.Reactor) = true;   // the next tick leaves them to the loop
            });
            server.AfterAPass();
            Assert.True(!server.IsParked(waiter), "the waiter ahead stayed parked: the ended recv's park counted the buffers handed back as taken");
            Assert.Equal("ping", Receive(waiterClient, 4, 3_000, "the waiter was never answered"));
            Assert.Equal("pong", Receive(endedClient, 4, 3_000, "the ended recv was never armed again"));
        });

        runner.Test("starved recv: ring per connection: a recv a full completion queue ended, its ring with a buffer the kernel can fill, is armed again in the next pass, not at the tick", () =>
        {
            using var server = new Server(OwnRings(slots: 4), Role.Hold);
            Peer ended = server.Peers[0];
            using Socket client = server.Connect(ended);
            client.Send(new byte[4 * 1024]);
            ended.AwaitHeldBytes(4 * 1024);   // every buffer of its ring
            client.Send("more"u8);
            server.AwaitParked(ended);

            // A buffer of its ring free again, which the pass has looked at already; then a full completion queue ends its recv.
            server.On(() =>
            {
                ulong entry = server.TakeOutOfLine(ended);
                ended.HandBack(1);
                RingRefilledOf(server.Reactor) = false;
                RecvEnded(server.Reactor, ended.Conn, (ushort)(entry >> 32));
                RestartedOf(server.Reactor) = true;   // the next tick leaves it to the loop
            });
            server.AfterAPass();
            Assert.True(!server.IsParked(ended), "the pass after its recv ended didn't arm it again, with a buffer free in its ring");
            Assert.True(SpinWait.SpinUntil(() => ended.HeldBytes == 3 * 1024 + 4, 3_000), "its recv was never armed again");
        }, skip: !TestServer.KernelAtLeast(6, 12));
    }

    // On the reactor: the flag by which the kernel shows completions waiting in its overflow list. It clears it only when
    // it empties a list it had, so with none it is set and cleared here by hand.
    private static unsafe void Overflowed(Reactor reactor, bool waiting)
    {
        const uint IORING_SQ_CQ_OVERFLOW = 1u << 1;
        ref uint flags = ref *SqFlagsOf(RingOf(reactor));
        if (waiting)
        {
            Interlocked.Or(ref flags, IORING_SQ_CQ_OVERFLOW);
        }
        else
        {
            Interlocked.And(ref flags, ~IORING_SQ_CQ_OVERFLOW);
        }
    }

    // The bug as it happens: eight connections each sending a whole ring's worth (four 1 KiB buffers), a submission queue
    // of two and a completion queue of four that they overflow, handlers that hold their buffers a moment, and a quiet
    // end to every round, so a waiter the loop missed is never rescued by someone else's buffer coming back. On main it
    // left a connection unanswered in 8 of 8 runs, by round 134 at the latest.
    private static void RegisterStress(Runner runner)
    {
        runner.Test("starved recv: shared ring: connections overflowing the completion queue, every round answered", () =>
        {
            const int Clients = 8, Rounds = 300, Request = 4 * 1024;
            var config = new ServerConfig
            {
                RingEntries = 2,
                RecvBufferSize = 1024,
                RecvSlots = 4,
                Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 64, RecvQueueEntries = 64 },
            };
            (int port, _, _) = TestServer.StartConfigured(async conn =>
            {
                int got = 0;
                var holding = new List<SpscRecvRing.Item>();
                while (true)
                {
                    RecvSnapshot snapshot = await conn.ReadAsync();
                    while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (item.HasBuffer)
                        {
                            got += item.Len;
                            holding.Add(item);
                        }
                    }
                    if (snapshot.IsClosed)
                    {
                        holding.ForEach(held => conn.ReturnBuffer(in held));
                        return;
                    }

                    await Task.Yield();   // a moment, holding them
                    holding.ForEach(held => conn.ReturnBuffer(in held));
                    holding.Clear();
                    while (got >= Request)
                    {
                        got -= Request;
                        conn.Write("ok"u8);
                        await conn.FlushAsync();
                    }
                }
            }, config);

            var clients = new Socket[Clients];
            try
            {
                for (int c = 0; c < Clients; c++)
                {
                    clients[c] = Connect(port, 3_000);
                }
                var request = new byte[Request];
                var answer = new byte[2];
                for (int round = 0; round < Rounds; round++)
                {
                    foreach (Socket client in clients)
                    {
                        client.Send(request);
                    }
                    for (int c = 0; c < Clients; c++)
                    {
                        try
                        {
                            clients[c].ReceiveExactlyInto(answer);
                        }
                        catch (SocketException e) when (e.SocketErrorCode == SocketError.TimedOut)
                        {
                            throw new Exception($"round {round}: client {c} was never answered: its recv was left parked");
                        }
                    }
                }
            }
            finally
            {
                foreach (Socket? client in clients)
                {
                    client?.Dispose();
                }
            }
        });
    }

    // Two waiters parked on an empty shared ring, the holder's buffers back, and nothing counted left for them, as if a
    // pass had restarted others for those buffers which then came back: only a tick restarts them.
    private static (Socket Holder, Socket First, Socket Second) Starve(Server server, Peer holder, Peer first, Peer second)
    {
        Socket holderClient = server.Connect(holder);
        holderClient.Send(new byte[4 * 1024]);
        holder.AwaitHeldBytes(4 * 1024);
        Socket firstClient = server.Connect(first);
        Socket secondClient = server.Connect(second);
        firstClient.Send("1"u8);
        server.AwaitParked(first);
        secondClient.Send("2"u8);
        server.AwaitParked(second);

        (ulong a, ulong b) = server.On(() => (server.TakeOutOfLine(first), server.TakeOutOfLine(second)));
        server.On(() =>
        {
            holder.HandBack();
            RearmedForOf(server.Reactor) = ReturnedOf(server.Reactor);
            RecvCompletedShared(server.Reactor, (int)(uint)a, (ushort)(a >> 32), -ENOBUFS, 0);
            RecvCompletedShared(server.Reactor, (int)(uint)b, (ushort)(b >> 32), -ENOBUFS, 0);
            RearmedForOf(server.Reactor) = ReturnedOf(server.Reactor);
        });
        return (holderClient, firstClient, secondClient);
    }

    private static ServerConfig SharedRing(int slots) => new()
    {
        RecvBufferSize = 1024,
        RecvSlots = slots,
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
    };

    private static ServerConfig OwnRings(int slots) => new()
    {
        Incremental = new IncrementalOptions { MaxConnections = 8, RecvSlots = slots, RecvBufferSize = 1024 },
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
    };

    private enum Role { Hold, Echo }

    // A connection of the server's: one that holds every buffer it receives until handed back, or one that echoes what
    // it receives and hands the buffers back at once.
    private sealed class Peer(int index, Role role)
    {
        public readonly int Index = index;
        public readonly Role Role = role;
        public readonly TaskCompletionSource<TcpConnection> Accepted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly ConcurrentQueue<SpscRecvRing.Item> Held = new();
        private int _heldBytes;

        public TcpConnection Conn => Accepted.Task.Result;

        public int HeldBytes => Volatile.Read(ref _heldBytes);

        public void Hold(in SpscRecvRing.Item item)
        {
            Held.Enqueue(item);
            Interlocked.Add(ref _heldBytes, item.Len);
        }

        public void AwaitHeldBytes(int bytes)
            => Assert.True(SpinWait.SpinUntil(() => HeldBytes == bytes, 5_000), $"connection {Index} holds {HeldBytes} bytes, not {bytes}");

        // On the reactor: what it holds goes back, all of it or so many buffers.
        public void HandBack(int count = int.MaxValue)
        {
            for (int i = 0; i < count && Held.TryDequeue(out SpscRecvRing.Item item); i++)
            {
                Interlocked.Add(ref _heldBytes, -item.Len);
                Conn.ReturnBuffer(in item);
            }
        }
    }

    private sealed class Server : IDisposable
    {
        public readonly Reactor Reactor;
        public readonly int Port;
        public readonly Peer[] Peers;
        public readonly ConcurrentQueue<int> Served = new();   // the echoes' indexes, as they read

        // Peers by the port their client connects from: the server's own start-up probe is nobody's.
        private readonly ConcurrentDictionary<int, Peer> _byPort = new();

        public Server(ServerConfig config, params Role[] roles)
        {
            Peers = roles.Select((role, i) => new Peer(i, role)).ToArray();
            (Port, Reactor, _) = TestServer.StartConfigured(async conn =>
            {
                if (!_byPort.TryGetValue(PeerPortOf(conn.ClientFd), out Peer? peer))
                {
                    return;
                }
                int index = peer.Index;
                peer.Accepted.SetResult(conn);
                while (true)
                {
                    RecvSnapshot snapshot = await conn.ReadAsync();
                    var echo = new List<byte>();
                    while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (!item.HasBuffer)
                        {
                            continue;
                        }
                        if (peer.Role == Role.Hold)
                        {
                            peer.Hold(in item);
                        }
                        else
                        {
                            echo.AddRange(item.AsSpan().ToArray());
                            conn.ReturnBuffer(in item);
                        }
                    }
                    if (echo.Count > 0)
                    {
                        Served.Enqueue(index);
                        conn.Write(echo.ToArray());
                        await conn.FlushAsync();
                    }
                    if (snapshot.IsClosed)
                    {
                        return;
                    }
                }
            }, config);
        }

        // A client whose connection is that peer's, accepted before this returns.
        public Socket Connect(Peer peer)
        {
            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true, ReceiveTimeout = 5_000 };
            client.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            _byPort[((IPEndPoint)client.LocalEndPoint!).Port] = peer;
            client.Connect(IPAddress.Loopback, Port);
            Assert.True(peer.Accepted.Task.Wait(5_000), $"connection {peer.Index} was never accepted");
            return client;
        }

        public T On<T>(Func<T> body)
        {
            using var done = new ManualResetEventSlim();
            T result = default!;
            Exception? failure = null;
            Reactor.ScheduleOnReactor(_ =>
            {
                try
                {
                    result = body();
                }
                catch (Exception e)
                {
                    failure = e;
                }
                done.Set();
            }, null);
            Assert.True(done.Wait(10_000), "the reactor never ran what was posted to it");
            if (failure is not null)
            {
                throw failure;
            }
            return result;
        }

        public void On(Action body) => On(() =>
        {
            body();
            return 0;
        });

        public bool IsParked(Peer peer) => On(() => LineOf(Reactor).Exists(e => (int)(uint)e == SlotOf(peer.Conn)));

        public void AwaitParked(Peer peer)
            => Assert.True(SpinWait.SpinUntil(() => IsParked(peer), 5_000), $"connection {peer.Index}'s recv never parked");

        // On the reactor: the peer's place in the line, taken out, as if its -ENOBUFS hadn't been seen yet.
        public ulong TakeOutOfLine(Peer peer)
        {
            List<ulong> line = LineOf(Reactor);
            int at = line.FindIndex(e => (int)(uint)e == SlotOf(peer.Conn));
            Assert.True(at >= 0, $"connection {peer.Index} isn't in the line");
            ulong entry = line[at];
            line.RemoveAt(at);
            return entry;
        }

        // Once this returns, the reactor has run a whole pass since, the restart of what is parked included: a timeout
        // submitted on it completes only past that pass's enter.
        public void AfterAPass()
        {
            var done = new Done();
            On(() => Reactor.SubmitTimeout(1_000_000, done));
            Assert.True(done.Event.Wait(5_000), "the reactor never came round");
        }

        public void Dispose()
        {
        }
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int getpeername(int fd, byte[] address, ref int length);

    // The port a connection's peer, here a client of the test's, connects from (sockaddr_in: big-endian, at 2).
    private static int PeerPortOf(int fd)
    {
        var address = new byte[16];
        int length = address.Length;
        return getpeername(fd, address, ref length) == 0 ? (address[2] << 8) | address[3] : -1;
    }

    private sealed class Done : IRingCompletion
    {
        public readonly ManualResetEventSlim Event = new();

        public void Complete(int result) => Event.Set();
    }

    private static Socket Connect(int port, int receiveTimeoutMs)
    {
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true, ReceiveTimeout = receiveTimeoutMs };
        client.Connect(IPAddress.Loopback, port);
        return client;
    }

    private static string Exchange(Socket client, string message)
    {
        client.Send(Encoding.ASCII.GetBytes(message));
        return Receive(client, message.Length, 5_000, "no answer");
    }

    private static string Receive(Socket client, int length, int timeoutMs, string failure)
    {
        client.ReceiveTimeout = timeoutMs;
        var buffer = new byte[length];
        try
        {
            client.ReceiveExactlyInto(buffer);
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.TimedOut)
        {
            throw new Exception(failure);
        }
        return Encoding.ASCII.GetString(buffer);
    }

    private static void ReceiveExactlyInto(this Socket client, byte[] buffer)
    {
        for (int got = 0; got < buffer.Length;)
        {
            int n = client.Receive(buffer, got, buffer.Length - got, SocketFlags.None);
            if (n == 0)
            {
                throw new Exception($"closed after {got} of {buffer.Length} bytes");
            }
            got += n;
        }
    }
}
