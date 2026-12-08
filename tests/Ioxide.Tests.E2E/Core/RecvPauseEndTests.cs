using System.Net.Sockets;
using System.Runtime.CompilerServices;
using ioxide;
using static Ioxide.Tests.RecvPauseTests;

namespace Ioxide.Tests;

/// <summary>
/// RecvPauseTests' pause with a connection's ends, its moves (TcpOptions.Rebalance) and a ring per connection. A paused
/// connection has no recv armed, so nothing comes from the kernel to end it: whatever ends it arms its recv again, and its
/// client's FIN then ends it as ever.
/// </summary>
internal static class RecvPauseEndTests
{
    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_Generation")]
    private static extern int GenerationOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "PauseRecv")]
    private static extern void PauseRecv(Reactor reactor, TcpConnection conn, ushort gen, bool armed);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "RecvOver")]
    private static extern void RecvOver(Reactor reactor, TcpConnection conn);

    public static void Register(Runner runner)
    {
        RegisterEnds(runner);
        RegisterMoves(runner);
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
                    Config(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, ReadTimeoutMs = 0, SendTimeoutMs = 0 }), moves: false);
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
            using var server = new MoveFleet(1, _ => Idle(gate.Task), Config(), moves: false);
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt);
            peer.AwaitPause(PauseDown);

            int generation = GenerationOf(peer.Conn);
            server.A.Stop();
            gate.SetResult();   // the handler returns off the reactor, which posts its release there
            Assert.True(server.Threads[0].Join(10_000), "the reactor never stopped");
            Assert.True(GenerationOf(peer.Conn) != generation, "the stop never let the paused connection go: nothing armed its recv again");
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
            }, Config(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 8, ReadTimeoutMs = 0, SendTimeoutMs = 0 }, buffer: 1),
                moves: false);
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

    private static void RegisterMoves(Runner runner)
    {
        // Its recv is down, so a move's cancel would find nothing, and the move wait for a completion that never comes.
        runner.Test("recv pause: a paused connection isn't moved, and is once its recv is armed again", () =>
        {
            const int sent = PauseAt + 4;
            var gate = new TaskCompletionSource();
            using var fleet = new MoveFleet(2, conn => ReadStream(conn, gate.Task, sent * Message, (sent + 1) * Message),
                MoveFleet.Shared(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8 }));
            PausePeer peer = PausePeer.Connect(fleet, fleet.A);
            peer.SendQueued(PauseAt);
            peer.AwaitPause(PauseDown);
            peer.SendEach(sent - PauseAt);

            Assert.True(!Moves.Begin(peer.Conn, fleet.B), "the paused connection's move began");
            Assert.Equal(PauseDown, Pause(peer.Conn));

            Moves.On(fleet.A, () => gate.SetResult());
            Assert.Equal($"in order: {sent * Message}\n", peer.ReadLine());
            Moves.To(peer.Conn, fleet.B);
            peer.SendEach(1);
            Assert.Equal($"in order: {(sent + 1) * Message}\n", peer.ReadLine());
        });

        // What the recv brings once a move's cancel is out is queued without a pause, the move having the recv. Set up here as
        // if the queue had got to half that way: the pause undone, the move begun, its cancel's end in. Given up then, the
        // move leaves the recv down for the pause, as such a completion would have, not armed again.
        runner.Test("recv pause: a move given up with the queue half full leaves the recv down for its reader to resume", () =>
        {
            const int sent = PauseAt + 4;
            var gate = new TaskCompletionSource();
            using var fleet = new MoveFleet(2, conn => ReadStream(conn, gate.Task, sent * Message),
                MoveFleet.Shared(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8 }));
            PausePeer peer = PausePeer.Connect(fleet, fleet.A);
            peer.SendQueued(PauseAt);
            peer.AwaitPause(PauseDown);
            peer.SendEach(sent - PauseAt);
            peer.AwaitUnread((sent - PauseAt) * Message);

            Moves.On(fleet.A, () =>
            {
                PauseOf(peer.Conn) = PauseNone;
                Assert.True(Moves.StartMove(fleet.A, peer.Conn, fleet.B), "the move was refused");
                RecvOver(fleet.A, peer.Conn);
            });
            Moves.GiveUp(peer.Conn);
            Moves.WaitFor(peer.Conn, Moves.None);
            AfterAPass(fleet.A);
            AfterAPass(fleet.A);
            Assert.Equal(PauseDown, Pause(peer.Conn));
            Assert.True(PausePeer.Unread(peer.Conn) == (sent - PauseAt) * Message, $"the recv was armed again: {PausePeer.Unread(peer.Conn)} bytes left in the kernel");

            Moves.On(fleet.A, () => gate.SetResult());
            Assert.Equal($"in order: {sent * Message}\n", peer.ReadLine());
        });

        // As a completion that left the queue half full would, while the move's cancel is out.
        runner.Test("recv pause: a connection whose recv its move is cancelling doesn't pause: the move has the recv", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell);
            (Socket client, TcpConnection conn) = fleet.Connect(fleet.A);
            Assert.Equal("0a", MoveFleet.Exchange(client, "a"));
            Moves.On(fleet.A, () =>
            {
                Assert.True(Moves.StartMove(fleet.A, conn, fleet.B), "the move was refused");
                PauseRecv(fleet.A, conn, (ushort)Moves.TagGenOf(conn), armed: true);
                Assert.Equal(PauseNone, Pause(conn));
            });
            Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));
            Assert.Equal("1b", MoveFleet.Exchange(client, "b"));
        });
    }

    // A ring per connection holds an item of the queue per buffer at most: its slices merge until its buffer is full or
    // taken, and a buffer goes back only once every item of it has. So the queue gets to half only with a ring of half its
    // entries or more.
    private static void RegisterOwnRings(Runner runner)
    {
        // Sixteen buffers of 1 KiB and 16-byte messages, each its own completion: the 64 slices of a buffer merge into one item
        // while the handler takes none, so when the ring runs out the queue holds 16, and the pause, at 64, never comes.
        runner.Test("recv pause: ring per connection: slices merge into an item per buffer, so a ring of fewer buffers than half the queue runs out first, and its recv waits for a buffer instead of pausing", () =>
        {
            const int slots = 16, size = 1024, bytes = slots * size + Message;
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ReadStream(conn, gate.Task, bytes), OwnRings(slots), moves: false);
            PausePeer peer = PausePeer.Connect(server);
            for (int i = 0; i < slots * size / Message; i++)
            {
                peer.SendEach(1);
                Assert.True(SpinWait.SpinUntil(() => PausePeer.Unread(peer.Conn) == 0, 5_000),
                    $"message {i} was never received: {Queued(peer.Conn)} queued, the pause at {Pause(peer.Conn)}");
            }
            Assert.Equal(slots, Queued(peer.Conn));
            peer.SendEach(1);   // no buffer left for it
            Assert.True(SpinWait.SpinUntil(() => On(server.A, () => InLine(server.A, peer.Conn)), 5_000),
                $"its recv never ran out of buffers: {Queued(peer.Conn)} queued");
            Assert.Equal(PauseNone, Pause(peer.Conn));

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"in order: {bytes}\n", peer.ReadLine());
        }, skip: !TestServer.KernelAtLeast(6, 12));

        // A kilobyte a message, each a buffer of its own.
        runner.Test("recv pause: ring per connection: with a ring of half the queue or more, the recv pauses once the queue is half full, and resumes; the handler gets every byte in order", () =>
        {
            const int size = 1024, bytes = PauseAt * size + 16 * 1024;
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ReadStream(conn, gate.Task, bytes), OwnRings(2 * Entries), moves: false);
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt, size);
            peer.AwaitPause(PauseDown);
            peer.SendAtOnce(bytes - PauseAt * size);

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"in order: {bytes}\n", peer.ReadLine());
            Assert.True(!peer.Conn.RecvOverflowed, "the queue overflowed");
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

    private static ServerConfig OwnRings(int slots) => new()
    {
        Udp = null,
        Incremental = new IncrementalOptions { MaxConnections = 8, RecvSlots = slots, RecvBufferSize = 1024 },
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8 },
    };
}
