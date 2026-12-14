using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using ioxide;
using static Ioxide.Tests.RecvPauseTests;

namespace Ioxide.Tests;

/// <summary>
/// RecvPauseTests' pause with a connection's ends, and a ring per connection, which pauses nothing. A paused connection
/// has no recv armed, so nothing comes from the kernel to end it: whatever ends it arms its recv again, and its client's
/// FIN then ends it as ever.
/// </summary>
internal static class RecvPauseEndTests
{
    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_Generation")]
    private static extern int GenerationOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "PauseRecv")]
    private static extern void PauseRecv(Reactor reactor, TcpConnection conn, ushort gen, bool armed);

    public static void Register(Runner runner)
    {
        RegisterEnds(runner);
        RegisterOwnRings(runner);
    }

    private static void RegisterEnds(Runner runner)
    {
        foreach (bool abort in new[] { false, true })
        {
            string how = abort ? "that is aborted" : "whose handler returns";
            runner.Test($"recv pause: a paused connection {how} reads on to its client's FIN, dropping what it sends, and is let go there", () =>
            {
                var gate = new TaskCompletionSource();
                using var server = new MoveFleet(1, _ => Idle(gate.Task),
                    Config(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, ReadTimeoutMs = 0, SendTimeoutMs = 0 }));
                PausePeer peer = PausePeer.Connect(server);
                peer.SendQueued(PauseAt);
                peer.AwaitPause(PauseDown);
                peer.SendEach(16);
                peer.AwaitUnread(16 * Message);

                if (abort)
                {
                    peer.Conn.Abort();
                }
                else
                {
                    Moves.On(server.A, () => gate.SetResult());   // it returns on its reactor
                }
                Assert.True(SpinWait.SpinUntil(() => PausePeer.Unread(peer.Conn) == 0, 5_000),
                    $"its recv was never armed again: {PausePeer.Unread(peer.Conn)} bytes wait in the kernel, the pause at {Pause(peer.Conn)}");
                Assert.Equal(0, peer.Client.Receive(new byte[Message]));   // the server's FIN
                gate.TrySetResult();

                peer.Client.Shutdown(SocketShutdown.Send);
                MoveFleet.AwaitLive(server.A, 0);
            });
        }

        // The stop ends every connection as the sweep does, and waits for their recvs' completions to let them go.
        runner.Test("recv pause: a reactor that stops lets a paused connection go, as one whose recv is armed", () =>
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var server = new MoveFleet(1, _ => Idle(gate.Task), Config());
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt);
            peer.AwaitPause(PauseDown);

            int generation = GenerationOf(peer.Conn);
            server.A.Stop();
            gate.SetResult();   // the handler returns off the reactor, which posts its release there
            Assert.True(server.Threads[0].Join(10_000), "the reactor never stopped");
            Assert.True(GenerationOf(peer.Conn) != generation, "the stop never let the paused connection go: nothing armed its recv again");
        });

        // A client that resets while its connection is paused: what it sent waits in the kernel with the reset behind it. The
        // recv armed again once the handler has read the queue down must bring that, then the reset, which ends the connection.
        // Missed, the handler's next read waits for good here (ReadTimeoutMs 0), and the connection is held.
        runner.Test("recv pause: a client that resets while its connection is paused ends the connection once its handler has read what came before", () =>
        {
            var gate = new TaskCompletionSource();
            var ended = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var server = new MoveFleet(1, async conn =>
            {
                await gate.Task;
                long received = 0;
                while (true)
                {
                    RecvSnapshot snapshot = await conn.ReadAsync();
                    while (conn.TryGetItem(snapshot, out ioxide.utils.SpscRecvRing.Item item))
                    {
                        if (item.HasBuffer)
                        {
                            received += item.Len;
                            conn.ReturnBuffer(in item);
                        }
                    }
                    if (snapshot.IsClosed)
                    {
                        ended.TrySetResult(received);
                        return;
                    }
                }
            }, Config(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, ReadTimeoutMs = 0, SendTimeoutMs = 0 }));
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt);
            peer.AwaitPause(PauseDown);
            peer.SendEach(16);
            peer.AwaitUnread(16 * Message);
            peer.Client.LingerState = new LingerOption(true, 0);
            peer.Client.Close();
            Assert.True(SpinWait.SpinUntil(() => TcpState(peer.Conn) == TcpClose, 5_000), $"the reset never came: the socket is in state {TcpState(peer.Conn)}");

            Moves.On(server.A, () => gate.SetResult());
            Assert.True(ended.Task.Wait(5_000), $"the reset was never seen: the handler waits in a read, the pause at {Pause(peer.Conn)}, closed {peer.Conn.IsClosed}");
            MoveFleet.AwaitLive(server.A, 0);
        });

        // The handler returns between the completion that pauses the recv and the cancel's: the cancel's end finds the
        // connection ended for its handler, with the queue past RecvQueueResumeAt, and arms its recv again all the same, to
        // read on to its client's FIN. Set up here as the completion that takes the queue to the pause would leave it.
        runner.Test("recv pause: a handler that returns while its pause's cancel is out has the recv armed again at the cancel, and is let go at its client's FIN", () =>
        {
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, _ => Idle(gate.Task),
                Config(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, ReadTimeoutMs = 0, SendTimeoutMs = 0 }));
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt - 1);
            Moves.On(server.A, () =>
            {
                PauseRecv(server.A, peer.Conn, (ushort)Moves.GenerationOf(peer.Conn), armed: true);
                gate.SetResult();   // the handler returns on its reactor, ahead of the cancel
            });
            Assert.True(SpinWait.SpinUntil(() => peer.Conn.IsClosed && Pause(peer.Conn) == PauseNone, 5_000),
                $"its recv was never armed again: closed {peer.Conn.IsClosed}, the pause at {Pause(peer.Conn)}");

            peer.SendEach(4);
            Assert.True(SpinWait.SpinUntil(() => PausePeer.Unread(peer.Conn) == 0, 5_000), $"{PausePeer.Unread(peer.Conn)} bytes wait in the kernel");
            Assert.Equal(0, peer.Client.Receive(new byte[Message]));   // the server's FIN
            peer.Client.Shutdown(SocketShutdown.Send);
            MoveFleet.AwaitLive(server.A, 0);
        });

        // A life can end with its pause begun: an overflow in the batch that took the queue to the pause, or the client's FIN in
        // it. Set up here as such, the pause begun by hand and the client's FIN behind it. The pooled object's next life starts
        // with none, or its recv never pauses.
        runner.Test("recv pause: a connection let go with its pause begun pauses as ever in its next life", () =>
        {
            var first = new TaskCompletionSource();
            var end = new TaskCompletionSource();
            int accepted = 0;
            using var server = new MoveFleet(1, _ => Interlocked.Increment(ref accepted) == 1 ? Idle(first.Task) : Idle(end.Task),
                Config(new TcpOptions { WriteSlabSize = 4096, PoolMax = 1 }));
            try
            {
                PausePeer one = PausePeer.Connect(server);
                int generation = GenerationOf(one.Conn);
                Moves.On(server.A, () => PauseOf(one.Conn) = PauseCancelling);
                one.Client.Shutdown(SocketShutdown.Send);
                Assert.True(SpinWait.SpinUntil(() => one.Conn.IsClosed, 5_000), "the client's FIN never ended the connection");
                first.SetResult();
                Assert.True(SpinWait.SpinUntil(() => GenerationOf(one.Conn) != generation, 5_000), "the connection was never let go");

                PausePeer two = PausePeer.Connect(server);
                Assert.True(ReferenceEquals(two.Conn, one.Conn), "the next connection isn't the pooled one");
                two.SendQueued(PauseAt);
                two.AwaitPause(PauseDown);
            }
            finally
            {
                first.TrySetResult();
                end.TrySetResult();
            }
        });

        // A queue of 8 and a byte a buffer: one batch of 20 completions pauses the recv at the 4th and overflows the queue at
        // the 9th, with a send in flight, behind which the connection is torn down. The cancel the pause sent ends the recv as
        // the overflow's would have, and it isn't armed again: what the client sends from then on is left unread.
        runner.Test("recv pause: an overflow in the batch that pauses the recv tears the connection down behind its send, and its recv isn't armed again", () =>
        {
            var flushing = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource();
            using var server = new MoveFleet(1, async conn =>
            {
                RecvSnapshot first = await conn.ReadAsync();
                while (conn.TryGetItem(first, out ioxide.utils.SpscRecvRing.Item item))
                {
                    conn.ReturnBuffer(in item);
                }
                conn.Write(new byte[32 << 20]);   // more than the kernel takes while the client reads nothing
                ValueTask flush = conn.FlushAsync();
                flushing.TrySetResult(conn);
                await flush;
                await release.Task;
            }, Config(new TcpOptions
            {
                WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 8, RecvQueuePauseAt = 4, RecvQueueResumeAt = 2, ReadTimeoutMs = 0, SendTimeoutMs = 0,
            }, buffer: 1));
            try
            {
                (Socket client, _) = server.Connect();
                client.Send("x"u8);
                Assert.True(flushing.Task.Wait(5_000), "the handler never flushed");
                TcpConnection conn = flushing.Task.Result;
                Assert.True(SpinWait.SpinUntil(() => Moves.FlushOutstandingOf(conn), 5_000), "no flush in flight");

                using (Moves.Hold(server.A))
                {
                    client.Send(new byte[20]);
                    Assert.True(SpinWait.SpinUntil(() => PausePeer.Unread(conn) == 20, 5_000), $"{PausePeer.Unread(conn)} bytes wait in the kernel");
                }
                Assert.True(SpinWait.SpinUntil(() => conn.RecvOverflowed, 5_000), "the queue never overflowed");

                client.Send(new byte[4]);
                for (int pass = 0; pass < 4; pass++)
                {
                    AfterAPass(server.A);
                }
                Assert.True(PausePeer.Unread(conn) == 4, $"{PausePeer.Unread(conn)} of the 4 bytes sent after the overflow are left unread: its recv was armed again");
            }
            finally
            {
                release.TrySetResult();
            }
        });
    }

    // A ring per connection holds an item of the queue per buffer at most: its slices merge until its buffer is full or
    // taken, and a buffer goes back only once every item of it has. Its queue is sized from its ring, so it never
    // overflows, and its recv pauses nothing: once the handler holds every buffer, the recv waits for one (-ENOBUFS).
    private static void RegisterOwnRings(Runner runner)
    {
        // Sixteen buffers of 1 KiB and 16-byte messages, each its own completion: the 64 slices of a buffer merge into one item
        // while the handler takes none, so when the ring runs out the queue holds 16, all it has room for.
        runner.Test("recv pause: ring per connection: slices merge into an item per buffer, which a queue of the ring's size holds, and the recv waits for a buffer once the ring runs out", () =>
        {
            const int slots = 16, size = 1024, bytes = slots * size + Message;
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ReadStream(conn, gate.Task, bytes), OwnRings(slots, size));
            PausePeer peer = PausePeer.Connect(server);
            for (int i = 0; i < slots * size / Message; i++)
            {
                peer.SendEach(1);
                Assert.True(SpinWait.SpinUntil(() => PausePeer.Unread(peer.Conn) == 0 || peer.Conn.IsClosed, 5_000),
                    $"message {i} was never received: {Queued(peer.Conn)} queued");
                Assert.True(!peer.Conn.RecvOverflowed, $"message {i} overflowed the queue, with {Queued(peer.Conn)} queued");
            }
            Assert.Equal(slots, Queued(peer.Conn));
            peer.SendEach(1);   // no buffer left for it
            Assert.True(SpinWait.SpinUntil(() => On(server.A, () => InLine(server.A, peer.Conn)), 5_000),
                $"its recv never ran out of buffers: {Queued(peer.Conn)} queued");

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"in order: {bytes}\n", peer.ReadLine());
        }, skip: !TestServer.KernelAtLeast(6, 12));

        // 256 buffers of 16 bytes, a completion each, with RecvQueueEntries and RecvQueuePauseAt at their defaults, which are the
        // shared ring's: the handler takes none, and the queue holds all 256, with no pause, and the recv waits for a buffer.
        runner.Test("recv pause: ring per connection: the queue is sized from the ring, past RecvQueueEntries, and the recv doesn't pause at RecvQueuePauseAt: it waits for a buffer once the handler holds them all", () =>
        {
            const int slots = 256, bytes = (slots + 1) * Message;
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ReadStream(conn, gate.Task, bytes), OwnRings(slots, Message));
            PausePeer peer = PausePeer.Connect(server);
            peer.SendAtOnce(slots * Message);
            Assert.True(SpinWait.SpinUntil(() => Queued(peer.Conn) == slots || peer.Conn.IsClosed || Pause(peer.Conn) != PauseNone, 5_000),
                $"{Queued(peer.Conn)} of {slots} queued, the pause at {Pause(peer.Conn)}");
            Assert.True(!peer.Conn.RecvOverflowed, $"the queue overflowed at {Queued(peer.Conn)}");
            Assert.Equal(PauseNone, Pause(peer.Conn));
            Assert.Equal(slots, Queued(peer.Conn));

            peer.SendEach(1);   // no buffer left for it
            Assert.True(SpinWait.SpinUntil(() => On(server.A, () => InLine(server.A, peer.Conn)), 5_000),
                $"its recv never ran out of buffers: {Queued(peer.Conn)} queued, the pause at {Pause(peer.Conn)}");
            Assert.Equal(PauseNone, Pause(peer.Conn));

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"in order: {bytes}\n", peer.ReadLine());
        }, skip: !TestServer.KernelAtLeast(6, 12));
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvStarved")]
    private static extern ref List<ulong> LineOf(Reactor reactor);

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

    private static bool InLine(Reactor reactor, TcpConnection conn) => LineOf(reactor).Contains(NameOf(conn));

    private static ServerConfig OwnRings(int slots, int size) => new()
    {
        Udp = null,
        Incremental = new IncrementalOptions { MaxConnections = 8, RecvSlots = slots, RecvBufferSize = size },
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8 },
    };

    private const int TcpClose = 7;

    [DllImport("libc", SetLastError = true)]
    private static extern int getsockopt(int fd, int level, int name, ref byte value, ref uint length);

    // The kernel's TCP state of the connection's socket, TCP_INFO's first field: TcpClose after a reset.
    private static int TcpState(TcpConnection conn)
    {
        byte state = 0;
        uint length = 1;
        return getsockopt(conn.ClientFd, 6, 11, ref state, ref length) == 0 ? state : -1;
    }
}
