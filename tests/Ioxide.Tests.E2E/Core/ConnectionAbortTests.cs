using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Ending a connection from another thread (#673): <see cref="TcpConnection.Abort()"/>, which the pipe adapters'
/// <see cref="PipeReader.CancelPendingRead"/> and <see cref="PipeWriter.CancelPendingFlush"/> call. A read waiting on a
/// quiet client, and a flush waiting on a client that stopped reading, end at once, where they waited for the client or
/// for <see cref="TcpOptions.ReadTimeoutMs"/> and <see cref="TcpOptions.SendTimeoutMs"/>. The abort follows a connection
/// that moved, and a reader or writer kept past its connection's life aborts nothing.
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

        foreach (bool byCancel in new[] { false, true })
        {
            string how = byCancel ? "CancelPendingRead" : "Abort";
            runner.Test($"abort: {how} from another thread follows a connection moved to another reactor, and ends its read there", () =>
                ReadOfAMovedConnection(byCancel));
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
            Thread.Sleep(200);                 // past the reactor's pass that takes the two aborts

            Assert.Equal("third", Exchange(second, "third"));
            Assert.True(!again.IsClosed, "the next life was closed");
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

        using var fleet = new MoveFleet(1, async conn =>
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
                conn.DecRef();
            }
        }, moves: moves);

        (Socket client, TcpConnection conn) = fleet.Connect();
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
    private static string FlushEndedBy(bool moves, Action<TcpConnection, TcpConnectionPipeWriter> end)
    {
        var writers = new ConcurrentDictionary<TcpConnection, TcpConnectionPipeWriter>();
        var waiting = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>>();
        var outcomes = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>>();

        using var fleet = new MoveFleet(1, async conn =>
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
                conn.DecRef();
            }
        }, MoveFleet.Shared(new TcpOptions { WriteSlabSize = 4096, PoolMax = 8 }), moves: moves);

        (Socket _, TcpConnection conn) = fleet.Connect();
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
                conn.DecRef();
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

    private static TaskCompletionSource<string> OutcomeOf(ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>> outcomes, TcpConnection conn)
        => outcomes.GetOrAdd(conn, static _ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously));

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
            conn.DecRef();
        }
    }

    private static string Exchange(Socket client, string message)
    {
        client.Send(Encoding.ASCII.GetBytes(message));
        return MoveFleet.Receive(client, message.Length);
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
