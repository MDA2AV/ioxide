using System.IO.Pipelines;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A handler that falls behind its client slows the client down instead of losing the connection
/// (TcpOptions.RecvQueueEntries): once RecvQueuePauseAt deliveries are queued the connection's recv is cancelled, and what
/// the client sends waits in the kernel until the handler has read the queue down to RecvQueueResumeAt. Each client here
/// sends a stream of 16-byte messages, each its own completion until the pause: the next is sent once the server has queued
/// the last. RecvPauseEndTests has the pause with the ends of a connection and a ring per connection.
/// </summary>
internal static class RecvPauseTests
{
    internal const int PauseNone = 0, PauseCancelling = 1, PauseDown = 2;
    internal const int Message = 16;

    // TcpOptions' defaults, which every test here runs with but one: the queue, where the recv pauses and where it resumes.
    internal static readonly int Entries = new TcpOptions().RecvQueueEntries;
    internal static readonly int PauseAt = new TcpOptions().RecvQueuePauseAt;
    internal static readonly int ResumeAt = new TcpOptions().RecvQueueResumeAt;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvPause")]
    internal static extern ref int PauseOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recv")]
    private static extern ref SpscRecvRing QueueOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_Count")]
    private static extern int CountOf(SpscRecvRing queue);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvStarved")]
    private static extern ref List<ulong> LineOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "OnRecvEnded")]
    private static extern void RecvEnded(Reactor reactor, TcpConnection conn, ushort gen);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "TcpSweep")]
    private static extern void TcpSweep(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "ReadParkedMs")]
    private static extern ref long ReadParkedMsOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_nextCheckMs")]
    private static extern ref long[] NextCheckMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "SweepClosed")]
    private static extern ref bool SweepClosedOf(TcpConnection conn);

    public static void Register(Runner runner)
    {
        RegisterPause(runner);
        RegisterWaiting(runner);
        RegisterEndedFirst(runner);
    }

    private static void RegisterPause(Runner runner)
    {
        runner.Test("recv pause: a handler that stops reading while its client sends twice its queue's entries in small messages keeps the connection, and gets every byte in order once it reads", () =>
        {
            int sent = 2 * Entries;
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ReadStream(conn, gate.Task, sent * Message, (sent + 1) * Message), Config());
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt);
            peer.AwaitPause(PauseDown);
            peer.SendEach(sent - PauseAt);
            peer.AwaitUnread((sent - PauseAt) * Message);
            Assert.Equal(PauseAt, Queued(peer.Conn));   // the recv is down: what came since waits in the kernel

            Moves.On(server.A, () => gate.SetResult());   // the handler reads, on its reactor
            Assert.Equal($"in order: {sent * Message}\n", peer.ReadLine());
            peer.SendEach(1);
            Assert.Equal($"in order: {(sent + 1) * Message}\n", peer.ReadLine());
            Assert.True(!peer.Conn.RecvOverflowed, "the queue overflowed");
        });

        // The test's thread reads, so the resume is posted to the reactor. With the defaults, and with a queue and its two
        // points set otherwise.
        foreach (TcpOptions tcp in new[]
        {
            new TcpOptions { WriteSlabSize = 4096, PoolMax = 8 },
            new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 256, RecvQueuePauseAt = 100, RecvQueueResumeAt = 40 },
        })
        {
            int entries = tcp.RecvQueueEntries, pauseAt = tcp.RecvQueuePauseAt, resumeAt = tcp.RecvQueueResumeAt;
            string set = tcp.RecvQueuePauseAt == PauseAt ? "the defaults" : "set";
            runner.Test($"recv pause: the recv pauses once RecvQueuePauseAt deliveries are queued, and a reader on another thread resumes it once it has the queue down to RecvQueueResumeAt ({set}: {pauseAt} and {resumeAt} of {entries})", () =>
            {
                var end = new TaskCompletionSource();
                using var server = new MoveFleet(1, _ => Idle(end.Task), Config(tcp));
                try
                {
                    PausePeer peer = PausePeer.Connect(server);
                    peer.SendQueued(pauseAt - 1);
                    Assert.Equal(PauseNone, Pause(peer.Conn));
                    peer.SendQueued(1);
                    peer.AwaitPause(PauseDown);
                    peer.SendEach(resumeAt);
                    peer.AwaitUnread(resumeAt * Message);

                    var reader = new StreamReader(peer.Conn);
                    RecvSnapshot snapshot = peer.Conn.ReadAsync().AsTask().Result;   // at once: the queue holds pauseAt
                    for (int queued = pauseAt; queued > resumeAt + 1; queued--)
                    {
                        reader.Take(snapshot);
                        Assert.True(Pause(peer.Conn) == PauseDown, $"resumed with {queued - 1} queued, past {resumeAt}");
                    }
                    reader.Take(snapshot);
                    Assert.True(Pause(peer.Conn) != PauseDown, $"not resumed with {resumeAt} queued");

                    reader.ReadTo((pauseAt + resumeAt) * Message);
                    Assert.Equal(0, PausePeer.Unread(peer.Conn));
                }
                finally
                {
                    end.TrySetResult();
                }
            });
        }

        // The reader resumes the recv at RecvQueueResumeAt and takes nothing more, with a hundred 16-byte messages waiting in
        // the kernel: the resumed recv's first batch brings them a buffer each, three rounds of the kernel's 33 completions,
        // 99, which the queue has room for. They pass RecvQueuePauseAt, so the recv pauses again.
        runner.Test("recv pause: a resumed recv's first batch, with plenty waiting, fits what the queue has left at RecvQueueResumeAt", () =>
        {
            const int waiting = 100;
            var end = new TaskCompletionSource();
            using var server = new MoveFleet(1, _ => Idle(end.Task), Config(buffer: Message));
            try
            {
                PausePeer peer = PausePeer.Connect(server);
                peer.SendQueued(PauseAt);
                peer.AwaitPause(PauseDown);
                peer.SendAtOnce(waiting * Message);
                peer.AwaitUnread(waiting * Message);

                var reader = new StreamReader(peer.Conn);
                RecvSnapshot snapshot = peer.Conn.ReadAsync().AsTask().Result;
                for (int i = 0; i < PauseAt - ResumeAt; i++)
                {
                    reader.Take(snapshot);
                }
                Assert.True(SpinWait.SpinUntil(() => (PausePeer.Unread(peer.Conn) < waiting * Message && Pause(peer.Conn) == PauseDown)
                    || peer.Conn.IsClosed, 5_000), $"the resumed recv never paused again: the pause at {Pause(peer.Conn)}, {Queued(peer.Conn)} queued");
                Assert.True(!peer.Conn.RecvOverflowed, "the resumed recv's first batch overflowed the queue");

                reader.TakeAll(snapshot);
                reader.ReadTo((PauseAt + waiting) * Message);
            }
            finally
            {
                end.TrySetResult();
            }
        });

        // Its takes saw the recv still being cancelled; the reactor, setting it down, saw the queue still past RecvQueueResumeAt.
        // Neither resumed it, and the reader then waits for more: its read resumes it.
        runner.Test("recv pause: a read that waits resumes a recv the pause left down, when the reactor looked at the queue before its reader's takes", () =>
        {
            var end = new TaskCompletionSource();
            using var server = new MoveFleet(1, _ => Idle(end.Task), Config());
            try
            {
                PausePeer peer = PausePeer.Connect(server);
                peer.SendQueued(PauseAt);
                peer.AwaitPause(PauseDown);
                peer.SendEach(4);
                peer.AwaitUnread(4 * Message);

                Moves.On(server.A, () => PauseOf(peer.Conn) = PauseCancelling);
                var reader = new StreamReader(peer.Conn);
                reader.TakeAll(peer.Conn.ReadAsync().AsTask().Result);
                Assert.Equal(PauseCancelling, Pause(peer.Conn));
                Moves.On(server.A, () => PauseOf(peer.Conn) = PauseDown);

                Task<RecvSnapshot> read = peer.Conn.ReadAsync().AsTask();
                Assert.True(read.Wait(5_000), "the read that waited was never completed: nothing armed the recv again");
                reader.TakeAll(read.Result);
                reader.ReadTo((PauseAt + 4) * Message);
            }
            finally
            {
                end.TrySetResult();
            }
        });
    }

    private static void RegisterWaiting(Runner runner)
    {
        // A frame of 4 KiB in 16-byte messages: more of them than the whole queue holds. The parser examines what it has
        // and consumes none of it until the frame is whole.
        runner.Test("recv pause: a parser that waits for more than its queued chunks hold, having examined all of them, gets the rest", () =>
        {
            const int frame = 4096;
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ParseFrame(conn, gate.Task, frame), Config());
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt);
            peer.AwaitPause(PauseDown);
            peer.SendEach(frame / Message - PauseAt);
            peer.AwaitUnread(frame - PauseAt * Message);

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"a frame of {frame} in order\n", peer.ReadLine());
            Assert.True(!peer.Conn.RecvOverflowed, "the queue overflowed");
        });

        // The sweep with the read clock as old as it gets: a paused connection's handler is busy with what it has, so no read
        // of it waits on its peer.
        runner.Test("recv pause: the read timeout doesn't reap a paused connection: its handler is busy, not waiting on its client", () =>
        {
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ReadStream(conn, gate.Task, (PauseAt + 4) * Message),
                Config(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, ReadTimeoutMs = 1_000 }));
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt);
            peer.AwaitPause(PauseDown);
            peer.SendEach(4);
            peer.AwaitUnread(4 * Message);

            Moves.On(server.A, () =>
            {
                ReadParkedMsOf(peer.Conn) = 0;
                Array.Clear(NextCheckMsOf(server.A));   // due, as it would be by then
                TcpSweep(server.A);
            });
            Assert.True(!SweepClosedOf(peer.Conn) && !peer.Conn.IsClosed, "the sweep closed the paused connection");

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"in order: {(PauseAt + 4) * Message}\n", peer.ReadLine());
        });

        // One batch brings twenty 16-byte completions; the first takes the queue to RecvQueuePauseAt, and the recv's cancel goes
        // out behind the batch. The rest of it is queued past that.
        runner.Test("recv pause: what the recv brings in the batch that takes the queue to RecvQueuePauseAt is queued too, and it stays down after its last completion", () =>
        {
            const int burst = 20;
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ReadStream(conn, gate.Task, (PauseAt - 1 + burst) * Message), Config(buffer: Message));
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt - 1);
            using (Moves.Hold(server.A))
            {
                peer.SendEach(burst);
                peer.AwaitUnread(burst * Message);
            }
            peer.AwaitPause(PauseDown);
            Assert.Equal(PauseAt - 1 + burst, Queued(peer.Conn));
            Assert.Equal(0, PausePeer.Unread(peer.Conn));

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"in order: {(PauseAt - 1 + burst) * Message}\n", peer.ReadLine());
        });
    }

    // A recv whose cancel is out can end by itself first: it ran out of buffers, or a full completion queue ended it. The
    // cancel then finds nothing, and the recv's own end is the pause's: it stays down, not parked to be armed again.
    private static void RegisterEndedFirst(Runner runner)
    {
        // A ring of RecvQueuePauseAt buffers of 16 bytes: the message that takes the queue to the pause takes the last, and the
        // next finds none.
        runner.Test("recv pause: a recv being cancelled that runs out of buffers first stays down while the queue is past RecvQueueResumeAt", () =>
        {
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ReadStream(conn, gate.Task, (PauseAt + 1) * Message), Config(buffer: Message, slots: PauseAt));
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt - 1);
            using (Moves.Hold(server.A))
            {
                peer.SendEach(2);
                peer.AwaitUnread(2 * Message);
            }
            peer.AwaitPause(PauseDown);
            Assert.True(!On(server.A, () => LineOf(server.A).Contains(NameOf(peer.Conn))), "it was parked to be armed again");
            Assert.Equal(PauseAt, Queued(peer.Conn));
            Assert.Equal(Message, PausePeer.Unread(peer.Conn));

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"in order: {(PauseAt + 1) * Message}\n", peer.ReadLine());
        });

        // A ring of RecvQueuePauseAt buffers of 16 bytes, of which another connection holds 2: the 30th message takes the last,
        // and the 31st finds none, with the queue past RecvQueueResumeAt but short of the pause, so no pause has begun. Parked,
        // the recv would be armed afresh with the queue there, and a fresh recv's first batch can bring 99 completions, which
        // overflow 128 from 30.
        runner.Test("recv pause: a recv that runs out of buffers with its queue past RecvQueueResumeAt stays down for its reader to resume, though no pause had begun", () =>
        {
            int queued = PauseAt - 2, held = PauseAt - queued;
            var gate = new TaskCompletionSource();
            var holding = new System.Collections.Concurrent.ConcurrentQueue<SpscRecvRing.Item>();
            int accepted = 0;
            using var server = new MoveFleet(1, conn => Interlocked.Increment(ref accepted) == 1
                    ? Hold(conn, holding)
                    : ReadStream(conn, gate.Task, (queued + 1) * Message),
                Config(buffer: Message, slots: PauseAt));
            (Socket holder, _) = server.Connect();
            holder.Send(new byte[held * Message]);
            Assert.True(SpinWait.SpinUntil(() => holding.Count == held, 5_000), $"the other connection holds {holding.Count} buffers, not {held}");

            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(queued);
            peer.SendEach(1);
            peer.AwaitPause(PauseDown);
            Assert.True(!On(server.A, () => LineOf(server.A).Contains(NameOf(peer.Conn))), "it was parked to be armed again");
            Assert.Equal(queued, Queued(peer.Conn));
            Assert.Equal(Message, PausePeer.Unread(peer.Conn));

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"in order: {(queued + 1) * Message}\n", peer.ReadLine());
            GC.KeepAlive(holder);
        });

        // Down for real, then set back to being cancelled, as when a full completion queue ends the recv before its cancel finds
        // it: the end, made here, is that recv's last completion.
        runner.Test("recv pause: a recv being cancelled that a full completion queue ends first stays down while the queue is past RecvQueueResumeAt", () =>
        {
            var gate = new TaskCompletionSource();
            using var server = new MoveFleet(1, conn => ReadStream(conn, gate.Task, (PauseAt + 4) * Message), Config());
            PausePeer peer = PausePeer.Connect(server);
            peer.SendQueued(PauseAt);
            peer.AwaitPause(PauseDown);
            peer.SendEach(4);
            peer.AwaitUnread(4 * Message);

            Moves.On(server.A, () =>
            {
                PauseOf(peer.Conn) = PauseCancelling;
                RecvEnded(server.A, peer.Conn, (ushort)Moves.GenerationOf(peer.Conn));
            });
            Assert.Equal(PauseDown, Pause(peer.Conn));
            Assert.True(!On(server.A, () => LineOf(server.A).Contains(NameOf(peer.Conn))), "it was parked to be armed again");

            Moves.On(server.A, () => gate.SetResult());
            Assert.Equal($"in order: {(PauseAt + 4) * Message}\n", peer.ReadLine());
        });

        // A ring of 256 buffers of 16 bytes, of which another connection holds all the queue doesn't: the recv runs out with the
        // queue at RecvQueueResumeAt, which parks it to be armed again, and a hundred messages wait in the kernel by the time the
        // other connection hands its buffers back. Armed then, its first batch can bring 99 completions, which the queue has
        // room for at RecvQueueResumeAt.
        runner.Test("recv pause: a recv parked for a buffer with its queue at RecvQueueResumeAt, armed again with plenty waiting, doesn't overflow the queue", () =>
        {
            const int slots = 256, waiting = 100;
            int held = slots - ResumeAt;
            var gate = new TaskCompletionSource();
            var release = new TaskCompletionSource();
            var holding = new System.Collections.Concurrent.ConcurrentQueue<SpscRecvRing.Item>();
            int accepted = 0;
            using var server = new MoveFleet(1, conn => Interlocked.Increment(ref accepted) == 1
                    ? ReadStream(conn, gate.Task, (ResumeAt + 1 + waiting) * Message)
                    : HoldThenHandBack(conn, holding, held, release.Task),
                Config(buffer: Message, slots: slots));
            try
            {
                PausePeer peer = PausePeer.Connect(server);
                peer.SendQueued(ResumeAt);

                (Socket holder, _) = server.Connect();
                holder.Send(new byte[held * Message]);
                Assert.True(SpinWait.SpinUntil(() => holding.Count == held, 5_000), $"the other connection holds {holding.Count} buffers, not {held}");

                peer.SendEach(1);   // no buffer left for it
                Assert.True(SpinWait.SpinUntil(() => On(server.A, () => LineOf(server.A).Contains(NameOf(peer.Conn))), 5_000),
                    $"its recv never ran out of buffers: {Queued(peer.Conn)} queued, the pause at {Pause(peer.Conn)}");
                peer.SendAtOnce(waiting * Message);
                peer.AwaitUnread((1 + waiting) * Message);

                Moves.On(server.A, () => release.SetResult());   // the buffers come back on the reactor, and the recv is armed again
                Assert.True(SpinWait.SpinUntil(() => (PausePeer.Unread(peer.Conn) < (1 + waiting) * Message && Pause(peer.Conn) == PauseDown)
                    || peer.Conn.IsClosed, 5_000), $"the recv armed again never paused: the pause at {Pause(peer.Conn)}, {Queued(peer.Conn)} queued");
                Assert.True(!peer.Conn.RecvOverflowed, "the recv armed again overflowed the queue in its first batch");

                Moves.On(server.A, () => gate.SetResult());
                Assert.Equal($"in order: {(ResumeAt + 1 + waiting) * Message}\n", peer.ReadLine());
                GC.KeepAlive(holder);
            }
            finally
            {
                release.TrySetResult();
            }
        });
    }

    // ---- the stream ---------------------------------------------------------------------------------------------------

    /// <summary>Byte <paramref name="at"/> of the stream every client sends.</summary>
    internal static byte StreamByte(long at) => (byte)(at % 251);

    internal static int Queued(TcpConnection conn) => CountOf(QueueOf(conn));

    internal static int Pause(TcpConnection conn) => Volatile.Read(ref PauseOf(conn));

    internal static ulong NameOf(TcpConnection conn) => ((ulong)(ushort)Moves.GenerationOf(conn) << 32) | (uint)Moves.SlotOf(conn);

    /// <summary>The default queue, buffers of <paramref name="buffer"/> bytes, <paramref name="slots"/> of them.</summary>
    internal static ServerConfig Config(TcpOptions? tcp = null, int buffer = 4096, int slots = 256) => new()
    {
        RecvBufferSize = buffer,
        RecvSlots = slots,
        Udp = null,
        Tcp = tcp ?? new TcpOptions { WriteSlabSize = 4096, PoolMax = 8 },
    };

    /// <summary>A handler that reads nothing, for the test's thread to read its connection, and returns once told to.</summary>
    internal static async Task Idle(Task until) => await until;

    /// <summary>On the reactor, in one of its passes: what <paramref name="body"/> says there.</summary>
    internal static T On<T>(Reactor reactor, Func<T> body)
    {
        T result = default!;
        Moves.On(reactor, () => result = body());
        return result;
    }

    /// <summary>
    /// Reads nothing until its gate opens, then reads the stream, checking every byte and handing every buffer back: once
    /// <paramref name="at"/>'s next count of bytes has come in order it answers "in order: {count}", and at a byte out of
    /// order "out of order at {n}", and stops.
    /// </summary>
    internal static async Task ReadStream(TcpConnection conn, Task gate, params long[] at)
    {
        await gate;
        long received = 0;
        bool inOrder = true;
        for (int next = 0; next < at.Length && inOrder;)
        {
            RecvSnapshot snapshot = await conn.ReadAsync();
            while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
            {
                if (!item.HasBuffer)
                {
                    continue;
                }
                ReadOnlySpan<byte> bytes = item.AsSpan();
                for (int i = 0; i < bytes.Length && inOrder; i++, received++)
                {
                    inOrder = bytes[i] == StreamByte(received);
                }
                conn.ReturnBuffer(in item);
            }

            var answer = new StringBuilder();
            if (!inOrder)
            {
                answer.Append($"out of order at {received - 1}\n");
            }
            for (; inOrder && next < at.Length && received >= at[next]; next++)
            {
                answer.Append($"in order: {at[next]}\n");
            }
            if (answer.Length > 0)
            {
                conn.Write(Encoding.ASCII.GetBytes(answer.ToString()));
                await conn.FlushAsync();
            }
            if (snapshot.IsClosed)
            {
                return;
            }
        }
    }

    // Keeps every buffer it gets until its client closes, and hands them back then.
    private static async Task Hold(TcpConnection conn, System.Collections.Concurrent.ConcurrentQueue<SpscRecvRing.Item> held)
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
                while (held.TryDequeue(out SpscRecvRing.Item item))
                {
                    conn.ReturnBuffer(in item);
                }
                return;
            }
        }
    }

    // Takes `count` buffers and keeps them until `release` completes, then hands them back where it runs. Its recv can't tell
    // it when: with the ring empty, even its client's FIN finds no buffer.
    private static async Task HoldThenHandBack(TcpConnection conn, System.Collections.Concurrent.ConcurrentQueue<SpscRecvRing.Item> held,
        int count, Task release)
    {
        while (held.Count < count)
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
                break;
            }
        }
        await release;
        while (held.TryDequeue(out SpscRecvRing.Item item))
        {
            conn.ReturnBuffer(in item);
        }
    }

    // Through the pipe reader: everything held is examined and nothing consumed until a whole frame of the stream is in.
    private static async Task ParseFrame(TcpConnection conn, Task gate, int frame)
    {
        var pipe = new TcpConnectionDualPipe(conn);
        await gate;
        while (true)
        {
            ReadResult read = await pipe.Input.ReadAsync();
            if (read.Buffer.Length >= frame)
            {
                long at = 0;
                bool inOrder = true;
                foreach (ReadOnlyMemory<byte> segment in read.Buffer.Slice(0, frame))
                {
                    foreach (byte b in segment.Span)
                    {
                        inOrder &= b == StreamByte(at++);
                    }
                }
                pipe.Input.AdvanceTo(read.Buffer.GetPosition(frame));
                await pipe.Output.WriteAsync(Encoding.ASCII.GetBytes(inOrder ? $"a frame of {frame} in order\n" : "a frame out of order\n"));
                await pipe.Input.CompleteAsync();
                return;
            }
            pipe.Input.AdvanceTo(read.Buffer.Start, read.Buffer.End);
            if (read.IsCompleted)
            {
                await pipe.Input.CompleteAsync();
                return;
            }
        }
    }

    /// <summary>The test's thread reading a connection's stream through the raw API, as a reader off the reactor.</summary>
    internal sealed class StreamReader(TcpConnection conn)
    {
        private long _received;

        /// <summary>Takes one item of the snapshot, checks its bytes and hands its buffer back.</summary>
        public void Take(in RecvSnapshot snapshot)
        {
            Assert.True(conn.TryGetItem(snapshot, out SpscRecvRing.Item item), "the snapshot ran out");
            Check(item);
        }

        public void TakeAll(in RecvSnapshot snapshot)
        {
            while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
            {
                Check(item);
            }
        }

        /// <summary>Reads on until <paramref name="total"/> bytes of the stream are in.</summary>
        public void ReadTo(long total)
        {
            while (_received < total)
            {
                Task<RecvSnapshot> read = conn.ReadAsync().AsTask();
                Assert.True(read.Wait(5_000), $"no more came after {_received} of {total} bytes");
                TakeAll(read.Result);
                Assert.True(!read.Result.IsClosed || _received >= total, $"closed after {_received} of {total} bytes");
            }
            Assert.Equal(total, _received);
        }

        private void Check(in SpscRecvRing.Item item)
        {
            if (!item.HasBuffer)
            {
                return;
            }
            ReadOnlySpan<byte> bytes = item.AsSpan();
            for (int i = 0; i < bytes.Length; i++, _received++)
            {
                Assert.True(bytes[i] == StreamByte(_received), $"byte {_received} out of order");
            }
            conn.ReturnBuffer(in item);
        }
    }
}

/// <summary>A client sending the stream to its connection, and what the server holds of it.</summary>
internal sealed class PausePeer
{
    public readonly Socket Client;
    public readonly TcpConnection Conn;
    private long _sent;
    private readonly List<byte> _received = [];

    private PausePeer(Socket client, TcpConnection conn)
    {
        Client = client;
        Conn = conn;
    }

    public static PausePeer Connect(MoveFleet server)
    {
        (Socket client, TcpConnection conn) = server.Connect();
        return new PausePeer(client, conn);
    }

    /// <summary>Messages sent one by one, each its own completion: the next once the server has queued the last.</summary>
    public void SendQueued(int messages, int size = RecvPauseTests.Message)
    {
        for (int i = 0; i < messages; i++)
        {
            int queued = RecvPauseTests.Queued(Conn);
            SendEach(1, size);
            Assert.True(SpinWait.SpinUntil(() => RecvPauseTests.Queued(Conn) == queued + 1, 5_000),
                $"the message that ends at byte {_sent} was never queued: {RecvPauseTests.Queued(Conn)} queued, the pause at {RecvPauseTests.Pause(Conn)}");
        }
    }

    /// <summary>Messages sent one by one, a send each.</summary>
    public void SendEach(int messages, int size = RecvPauseTests.Message)
    {
        for (int i = 0; i < messages; i++)
        {
            SendAtOnce(size);
        }
    }

    /// <summary>The stream's next <paramref name="bytes"/>, in one send.</summary>
    public void SendAtOnce(int bytes)
    {
        var next = new byte[bytes];
        for (int b = 0; b < next.Length; b++)
        {
            next[b] = RecvPauseTests.StreamByte(_sent + b);
        }
        Client.Send(next);
        _sent += next.Length;
    }

    public void AwaitPause(int state)
        => Assert.True(SpinWait.SpinUntil(() => RecvPauseTests.Pause(Conn) == state, 5_000),
            $"the pause never got to {state}: it is at {RecvPauseTests.Pause(Conn)}, {RecvPauseTests.Queued(Conn)} queued");

    /// <summary>Waits until the server's socket holds <paramref name="bytes"/> nothing has read.</summary>
    public void AwaitUnread(int bytes)
        => Assert.True(SpinWait.SpinUntil(() => Unread(Conn) == bytes, 5_000), $"{Unread(Conn)} bytes wait in the kernel, not {bytes}");

    /// <summary>One line of the server's answers.</summary>
    public string ReadLine()
    {
        var buffer = new byte[256];
        while (true)
        {
            int end = _received.IndexOf((byte)'\n');
            if (end >= 0)
            {
                string line = Encoding.ASCII.GetString(_received.GetRange(0, end + 1).ToArray());
                _received.RemoveRange(0, end + 1);
                return line;
            }
            int n;
            try
            {
                n = Client.Receive(buffer);
            }
            catch (SocketException e)
            {
                return $"no answer: {e.SocketErrorCode}, {Encoding.ASCII.GetString(_received.ToArray())}";
            }
            if (n == 0)
            {
                return $"closed: {Encoding.ASCII.GetString(_received.ToArray())}";
            }
            _received.AddRange(buffer.AsSpan(0, n).ToArray());
        }
    }

    private const ulong Fionread = 0x541B;

    [DllImport("libc", SetLastError = true)]
    private static extern int ioctl(int fd, ulong request, out int value);

    /// <summary>Bytes received on the connection's socket that nothing has read yet.</summary>
    public static int Unread(TcpConnection conn) => ioctl(conn.ClientFd, Fionread, out int waiting) == 0 ? waiting : -1;
}
