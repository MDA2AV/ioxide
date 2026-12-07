using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// Ending a connection from another thread (#673): <see cref="TcpConnection.Abort()"/>, which the pipe adapters'
/// <see cref="PipeReader.CancelPendingRead"/> and <see cref="PipeWriter.CancelPendingFlush"/> call. A read waiting on a
/// quiet client, and a flush waiting on a client that stopped reading, end at once, where they waited for the client or
/// for <see cref="TcpOptions.ReadTimeoutMs"/> and <see cref="TcpOptions.SendTimeoutMs"/>. The abort follows a connection
/// that moved, and a reader or writer kept past its connection's life aborts or ends nothing.
/// </summary>
internal static class ConnectionAbortTests
{
    // Long enough that a read or flush still waiting is waiting, not slow: an ended one returns at once.
    private const int EndedWithinMs = 3_000;

    // Far past what the server's socket and a client that reads nothing can hold.
    private const int UnreadBytes = 32 * 1024 * 1024;

    public static void Register(Runner runner)
    {
        foreach (bool moves in new[] { false, true })
        {
            string server = moves ? "a connection that can move" : "a connection that can't move";
            runner.Test($"abort: Abort from another thread ends a read waiting on a quiet client, and the client sees the connection end ({server})", () =>
                Assert.Equal("read ended: canceled False, completed True, 0 bytes | client: connection ended",
                    ReadEndedBy(moves, static (conn, _) => conn.Abort())));

            runner.Test($"abort: CancelPendingRead from another thread aborts the connection, which ends a read waiting on a quiet client ({server})", () =>
                Assert.Equal("read ended: canceled False, completed True, 0 bytes | client: connection ended",
                    ReadEndedBy(moves, static (_, reader) => reader.CancelPendingRead())));

            runner.Test($"abort: Abort from another thread ends a flush waiting on a client that stopped reading ({server})", () =>
                Assert.Equal("flush ended: canceled False, completed True",
                    FlushEndedBy(moves, static (conn, _) => conn.Abort())));

            runner.Test($"abort: CancelPendingFlush from another thread aborts the connection, which ends a flush waiting on a client that stopped reading ({server})", () =>
                Assert.Equal("flush ended: canceled False, completed True",
                    FlushEndedBy(moves, static (_, writer) => writer.CancelPendingFlush())));
        }

        // Under ZeroCopySend too: the kernel keeps the send's buffer until the peer takes it, and the flush ends all the same.
        runner.Test("abort: Abort from another thread ends a zero-copy flush waiting on a client that stopped reading", () =>
            Assert.Equal("flush ended: canceled False, completed True",
                FlushEndedBy(moves: false, static (conn, _) => conn.Abort(), zeroCopy: true)));

        runner.Test("abort: CancelPendingFlush from another thread ends a zero-copy flush waiting on a client that stopped reading", () =>
            Assert.Equal("flush ended: canceled False, completed True",
                FlushEndedBy(moves: false, static (_, writer) => writer.CancelPendingFlush(), zeroCopy: true)));

        foreach (bool byCancel in new[] { false, true })
        {
            string how = byCancel ? "CancelPendingRead" : "Abort";
            runner.Test($"abort: {how} from another thread follows a connection moved to another reactor, and ends its read there", () =>
                ReadOfAMovedConnection(byCancel));
        }

        // A flush asked for just before the abort goes out ahead of its end. On the reactor its send is still in the ring when
        // the abort runs; from another thread, to a reactor busy until both are queued, it is still in the flush queue.
        runner.Test("abort: a write flushed on the reactor, then CancelPendingRead before the send went out: the client gets it before the end", () =>
        {
            using var fleet = new MoveFleet(1, async conn =>
            {
                var pipe = new TcpConnectionDualPipe(conn);
                try
                {
                    ReadResult go = await pipe.Input.ReadAsync();   // resumes on the reactor
                    pipe.Input.AdvanceTo(go.Buffer.End);
                    pipe.Output.Write("bye"u8);
                    ValueTask<FlushResult> flush = pipe.Output.FlushAsync();   // its send waits in the ring for the pass
                    pipe.Input.CancelPendingRead();
                    ReadResult end = await pipe.Input.ReadAsync();
                    pipe.Input.AdvanceTo(end.Buffer.End);
                    await flush;
                }
                finally
                {
                    pipe.Input.Complete();
                }
            }, moves: false);

            (Socket client, _) = fleet.Connect();
            client.Send("go"u8);
            Assert.Equal("bye", ReadToEnd(client));
        });

        runner.Test("abort: a write flushed from another thread, then CancelPendingRead, both queued while the reactor is busy: the client gets it before the end", () =>
        {
            var pipes = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<TcpConnectionDualPipe>>();
            using var fleet = new MoveFleet(1, async conn =>
            {
                var pipe = new TcpConnectionDualPipe(conn);
                try
                {
                    ReadResult go = await pipe.Input.ReadAsync();
                    pipe.Input.AdvanceTo(go.Buffer.End);
                    OutcomeOf(pipes, conn).TrySetResult(pipe);
                    ReadResult end = await pipe.Input.ReadAsync();   // until the abort
                    pipe.Input.AdvanceTo(end.Buffer.End);
                }
                finally
                {
                    pipe.Input.Complete();
                }
            }, moves: false);

            (Socket client, TcpConnection conn) = fleet.Connect();
            client.Send("go"u8);
            Task<TcpConnectionDualPipe> handed = OutcomeOf(pipes, conn).Task;
            Assert.True(handed.Wait(5_000), "the handler never read the client's go");
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");

            TcpConnectionDualPipe pipe = handed.Result;
            Task<FlushResult> flush;
            using (Moves.Hold(fleet.A))   // the reactor takes the abort in the drain the hold is in, before the flush queue's next
            {
                pipe.Output.Write("bye"u8);
                flush = pipe.Output.FlushAsync().AsTask();
                pipe.Input.CancelPendingRead();
            }

            Assert.Equal("bye", ReadToEnd(client));
            Assert.True(flush.Wait(5_000), "the flush never ended");
        });

        foreach (bool ownRings in new[] { false, true })
        {
            string mode = ownRings ? "ring per connection" : "shared ring";
            runner.Test($"abort: Abort of a connection whose recv is parked on -ENOBUFS ends its read, sends the client its FIN, and the read clock lets it go ({mode})", () =>
                StarvedAbort(ownRings), skip: ownRings && !TestServer.KernelAtLeast(6, 12));
        }

        runner.Test("abort: a reader and a writer kept past their connection's life abort nothing: their cancels leave the object's next life serving", () =>
        {
            var pipes = new ConcurrentQueue<(TcpConnection Conn, TcpConnectionDualPipe Pipe)>();
            using var fleet = new MoveFleet(1, async conn =>
            {
                var pipe = new TcpConnectionDualPipe(conn);
                pipes.Enqueue((conn, pipe));
                await Echo(pipe, conn);
            });

            (Socket first, TcpConnection conn) = fleet.Connect();
            Assert.Equal("first", Exchange(first, "first"));
            TcpConnectionDualPipe old = pipes.Single(p => ReferenceEquals(p.Conn, conn)).Pipe;
            first.Dispose();
            MoveFleet.AwaitLive(fleet.A, 0);

            (Socket second, TcpConnection again) = fleet.Connect();
            Assert.True(ReferenceEquals(conn, again), "the next connection is another object, so this proves nothing");
            Assert.Equal("second", Exchange(second, "second"));

            old.Input.CancelPendingRead();     // from the test's thread, for a life that has ended
            old.Output.CancelPendingFlush();
            Moves.On(fleet.A, () => { });      // behind the two aborts in the reactor's queue: they have run

            Assert.Equal("third", Exchange(second, "third"));
            Assert.True(!again.IsClosed, "the next life was closed");
        });

        // Its first Complete, so its end runs: on the reactor, where it would shut the next life's writing down.
        runner.Test("abort: a writer kept past its connection's life ends nothing when it is completed: the object's next life goes on serving", () =>
        {
            var pipes = new ConcurrentQueue<(TcpConnection Conn, TcpConnectionDualPipe Pipe)>();
            using var fleet = new MoveFleet(1, async conn =>
            {
                var pipe = new TcpConnectionDualPipe(conn);
                pipes.Enqueue((conn, pipe));
                await Echo(pipe, conn);   // completes the input only: the writer is never completed in its life
            });

            (Socket first, TcpConnection conn) = fleet.Connect();
            Assert.Equal("first", Exchange(first, "first"));
            TcpConnectionDualPipe old = pipes.Single(p => ReferenceEquals(p.Conn, conn)).Pipe;
            first.Dispose();
            MoveFleet.AwaitLive(fleet.A, 0);

            (Socket second, TcpConnection again) = fleet.Connect();
            Assert.True(ReferenceEquals(conn, again), "the next connection is another object, so this proves nothing");
            Assert.Equal("second", Exchange(second, "second"));

            old.Output.Complete();             // from the test's thread, for a life that has ended: its end is posted
            Moves.On(fleet.A, () => { });      // behind it in the reactor's queue: it has run

            Assert.Equal("third", Exchange(second, "third"));
            Assert.True(!again.IsClosed && !Moves.WriteSideEndedOf(again), "the next life was ended");
        });
    }

    /// <summary>
    /// A handler whose pipe read waits on a client that sends nothing, ended from the test's thread by
    /// <paramref name="end"/>: how the read ended, and what the client then sees of the connection.
    /// </summary>
    private static string ReadEndedBy(bool moves, Action<TcpConnection, TcpConnectionPipeReader> end)
    {
        var readers = new ConcurrentDictionary<TcpConnection, TcpConnectionPipeReader>();
        var outcomes = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>>();

        using var fleet = new MoveFleet(moves ? 2 : 1, async conn =>   // one reactor alone joins no fleet, so nothing can move
        {
            var reader = readers[conn] = new TcpConnectionPipeReader(conn);
            try
            {
                ReadResult read = await reader.ReadAsync();
                OutcomeOf(outcomes, conn).TrySetResult($"read ended: canceled {read.IsCanceled}, completed {read.IsCompleted}, {read.Buffer.Length} bytes");
                reader.AdvanceTo(read.Buffer.End);
            }
            catch (Exception e)
            {
                OutcomeOf(outcomes, conn).TrySetResult($"read threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                reader.Complete();
            }
        }, moves: moves);

        (Socket client, TcpConnection conn) = fleet.Connect();
        Assert.True(moves == (conn.RingHost is not Reactor), $"the connection {(moves ? "can't" : "can")} move");
        Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");
        end(conn, readers[conn]);

        Task<string> outcome = OutcomeOf(outcomes, conn).Task;
        Assert.True(outcome.Wait(EndedWithinMs), $"the read was still waiting {EndedWithinMs} ms after it was asked to end: {Moves.Describe(conn)}");
        return $"{outcome.Result} | client: {Ending(client)}";
    }

    /// <summary>
    /// A handler that sends <see cref="UnreadBytes"/> through a pipe writer to a client that reads none of it, so that its
    /// flush waits on the kernel's send, ended from the test's thread by <paramref name="end"/>: how the flush ended.
    /// </summary>
    private static string FlushEndedBy(bool moves, Action<TcpConnection, TcpConnectionPipeWriter> end, bool zeroCopy = false)
    {
        var writers = new ConcurrentDictionary<TcpConnection, TcpConnectionPipeWriter>();
        var waiting = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>>();
        var outcomes = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>>();

        using var fleet = new MoveFleet(moves ? 2 : 1, async conn =>
        {
            var writer = writers[conn] = new TcpConnectionPipeWriter(conn);
            try
            {
                writer.Write(new byte[UnreadBytes]);
                Task<FlushResult> flush = writer.FlushAsync().AsTask();
                await Task.WhenAny(flush, Task.Delay(500));   // the send is with the kernel by then, waiting on the window
                OutcomeOf(waiting, conn).TrySetResult(flush.IsCompleted ? "the socket took the whole response, so no flush waited" : "");

                FlushResult result = await flush;
                OutcomeOf(outcomes, conn).TrySetResult($"flush ended: canceled {result.IsCanceled}, completed {result.IsCompleted}");
            }
            catch (Exception e)
            {
                OutcomeOf(outcomes, conn).TrySetResult($"flush threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                writer.Complete();
            }
        }, MoveFleet.Shared(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, ZeroCopySend = zeroCopy }), moves: moves);

        (Socket _, TcpConnection conn) = fleet.Connect();
        Assert.True(moves == (conn.RingHost is not Reactor), $"the connection {(moves ? "can't" : "can")} move");
        Task<string> flushing = OutcomeOf(waiting, conn).Task;
        Assert.True(flushing.Wait(10_000), "the handler never got to flush");
        if (flushing.Result.Length > 0)
        {
            throw new SkipException(flushing.Result);
        }

        end(conn, writers[conn]);

        Task<string> outcome = OutcomeOf(outcomes, conn).Task;
        Assert.True(outcome.Wait(EndedWithinMs), $"the flush was still waiting {EndedWithinMs} ms after it was asked to end: {Moves.Describe(conn)}");
        return outcome.Result;
    }

    /// <summary>
    /// A read waiting on a quiet client, its connection moved to the fleet's second reactor meanwhile, ended from the
    /// test's thread: the abort goes where the connection is now, and the handler goes on there.
    /// </summary>
    private static void ReadOfAMovedConnection(bool byCancel)
    {
        var readers = new ConcurrentDictionary<TcpConnection, TcpConnectionPipeReader>();
        var outcomes = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>>();

        using var fleet = new MoveFleet(2, async conn =>
        {
            var reader = readers[conn] = new TcpConnectionPipeReader(conn);
            try
            {
                ReadResult read = await reader.ReadAsync();
                OutcomeOf(outcomes, conn).TrySetResult($"canceled {read.IsCanceled}, completed {read.IsCompleted}, on reactor {Reactor.Current?.ShardIndex}");
                reader.AdvanceTo(read.Buffer.End);
            }
            catch (Exception e)
            {
                OutcomeOf(outcomes, conn).TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                reader.Complete();
            }
        });

        (Socket client, TcpConnection conn) = fleet.Connect();
        Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");
        Moves.To(conn, fleet.B);

        if (byCancel)
        {
            readers[conn].CancelPendingRead();
        }
        else
        {
            conn.Abort();
        }

        Task<string> outcome = OutcomeOf(outcomes, conn).Task;
        Assert.True(outcome.Wait(EndedWithinMs), $"the read was still waiting {EndedWithinMs} ms after it was asked to end: {Moves.Describe(conn)}");
        Assert.Equal($"canceled False, completed True, on reactor {fleet.B.ShardIndex}", outcome.Result);
        Assert.Equal("connection ended", Ending(client));
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvStarved")]
    private static extern ref List<ulong> StarvedLineOf(Reactor reactor);

    /// <summary>
    /// A connection whose recv is parked on -ENOBUFS: the abort ends its handler's read and sends the client its FIN, as for
    /// any connection, and with nothing to see the client's FIN by, the read clock lets it go. Every handler keeps what it
    /// receives until its read ends. Shared ring: one client takes the reactor's four buffers, so the other's recv finds
    /// none. Ring per connection: the client fills its own four, and its next recv finds none.
    /// </summary>
    private static void StarvedAbort(bool ownRings)
    {
        var heldBytes = new ConcurrentDictionary<TcpConnection, int>();
        var outcomes = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>>();
        ServerConfig config = ownRings
            ? new ServerConfig
            {
                Udp = null,
                Incremental = new IncrementalOptions { MaxConnections = 8, RecvSlots = 4, RecvBufferSize = 1024 },
                Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64, ReadTimeoutMs = 500 },
            }
            : new ServerConfig
            {
                Udp = null,
                RecvBufferSize = 1024,
                RecvSlots = 4,
                Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64, ReadTimeoutMs = 500 },
            };

        using var fleet = new MoveFleet(1, async conn =>
        {
            var held = new List<SpscRecvRing.Item>();
            try
            {
                while (true)
                {
                    RecvSnapshot snapshot = await conn.ReadAsync();
                    while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (item.HasBuffer)
                        {
                            held.Add(item);
                            heldBytes.AddOrUpdate(conn, item.Len, (_, had) => had + item.Len);
                        }
                    }
                    if (snapshot.IsClosed)
                    {
                        OutcomeOf(outcomes, conn).TrySetResult("read ended: closed");
                        return;
                    }
                }
            }
            finally
            {
                foreach (SpscRecvRing.Item item in held)
                {
                    conn.ReturnBuffer(in item);   // on its reactor, in its life
                }
            }
        }, config, moves: false);
        Reactor reactor = fleet.A;

        TcpConnection starved;
        Socket starvedClient;
        if (ownRings)
        {
            (starvedClient, starved) = fleet.Connect();
            starvedClient.Send(new byte[4 * 1024]);
            Assert.True(SpinWait.SpinUntil(() => heldBytes.GetValueOrDefault(starved) == 4 * 1024, 5_000), "its own ring was never filled");
            starvedClient.Send("more"u8);
        }
        else
        {
            (Socket holderClient, TcpConnection holder) = fleet.Connect();
            holderClient.Send(new byte[4 * 1024]);
            Assert.True(SpinWait.SpinUntil(() => heldBytes.GetValueOrDefault(holder) == 4 * 1024, 5_000), "the ring was never emptied");
            (starvedClient, starved) = fleet.Connect();
            starvedClient.Send("ping"u8);
        }

        bool Parked()
        {
            bool parked = false;
            Moves.On(reactor, () => parked = StarvedLineOf(reactor).Exists(e => (int)(uint)e == Moves.SlotOf(starved)));
            return parked;
        }
        Assert.True(SpinWait.SpinUntil(Parked, 5_000), "its recv never parked on -ENOBUFS");
        Assert.True(Moves.ReadParkedOf(starved), $"its handler isn't waiting in a read: {Moves.Describe(starved)}");

        starved.Abort();

        Task<string> outcome = OutcomeOf(outcomes, starved).Task;
        Assert.True(outcome.Wait(EndedWithinMs), $"the read was still waiting {EndedWithinMs} ms after the abort: {Moves.Describe(starved)}");
        Assert.Equal("read ended: closed", outcome.Result);
        starvedClient.ReceiveTimeout = EndedWithinMs;
        Assert.Equal(0, starvedClient.Receive(new byte[64]));   // the FIN, not a reset, the client still connected

        // Let go by the read clock, 500 ms from the FIN. (The holder's own read clock may end it too, by then.)
        bool Gone()
        {
            bool gone = false;
            Moves.On(reactor, () => gone = !Moves.ConnectionsOf(reactor).Contains(starved));
            return gone;
        }
        Assert.True(SpinWait.SpinUntil(Gone, 5_000), $"still in the table 5 s after the abort: {Moves.Describe(starved)}");
    }

    private static TaskCompletionSource<T> OutcomeOf<T>(ConcurrentDictionary<TcpConnection, TaskCompletionSource<T>> outcomes, TcpConnection conn)
        => outcomes.GetOrAdd(conn, static _ => new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously));

    // Echoes what the client sends until the connection ends.
    private static async Task Echo(TcpConnectionDualPipe pipe, TcpConnection conn)
    {
        try
        {
            while (true)
            {
                ReadResult read = await pipe.Input.ReadAsync();
                foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                {
                    pipe.Output.Write(segment.Span);
                }
                pipe.Input.AdvanceTo(read.Buffer.End);

                FlushResult flushed = await pipe.Output.FlushAsync();
                if (read.IsCompleted || flushed.IsCompleted)
                {
                    return;
                }
            }
        }
        finally
        {
            pipe.Input.Complete();
        }
    }

    private static string Exchange(Socket client, string message)
    {
        client.Send(Encoding.ASCII.GetBytes(message));
        return MoveFleet.Receive(client, message.Length);
    }

    // Everything the client reads until the connection ends, and "(still open)" if it doesn't within the wait.
    private static string ReadToEnd(Socket client)
    {
        client.ReceiveTimeout = EndedWithinMs;
        var got = new MemoryStream();
        var buffer = new byte[64];
        try
        {
            int n;
            while ((n = client.Receive(buffer)) > 0)
            {
                got.Write(buffer, 0, n);
            }
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionReset)
        {
            // ended by a reset
        }
        catch (SocketException e) when (e.SocketErrorCode is SocketError.TimedOut or SocketError.WouldBlock)
        {
            return Encoding.ASCII.GetString(got.ToArray()) + " (still open)";
        }
        return Encoding.ASCII.GetString(got.ToArray());
    }

    // What the client sees of the connection: its end (the server's FIN, or a reset), or nothing within the wait.
    private static string Ending(Socket client)
    {
        client.ReceiveTimeout = EndedWithinMs;
        try
        {
            int n = client.Receive(new byte[64]);
            return n == 0 ? "connection ended" : $"{n} bytes";
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionReset)
        {
            return "connection ended";
        }
        catch (SocketException e) when (e.SocketErrorCode is SocketError.TimedOut or SocketError.WouldBlock)
        {
            return "still open";
        }
    }
}
