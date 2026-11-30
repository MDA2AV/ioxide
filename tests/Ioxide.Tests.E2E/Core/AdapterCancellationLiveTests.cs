using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Cancels racing what else happens to a connection (#673): bytes arriving while reads are canceled, sends completing while
/// flushes are, the connection moving between reactors, and flushes canceled from the reactor's own thread. In each,
/// every cancel ends a read or a flush, and every byte arrives once, in order.
/// </summary>
/// <remarks>
/// A canceled flush leaves its bytes in one of two places: staged, when the cancel came before it began, or with the
/// kernel, its caller let go. The writer's next flush carries the first and waits for the second, so a writer that
/// flushes until a flush is not canceled never has a write refused.
/// </remarks>
internal static class AdapterCancellationLiveTests
{
    private static readonly string[] ReadKinds = ["CancelPendingRead", "pipe token", "stream token"];

    public static void Register(Runner runner)
    {
        foreach (string kind in ReadKinds)
        {
            runner.Test($"live: {kind} from another thread while the client streams 16 MiB: every byte arrives once, in order, and every cancel ends a read, during and after", () =>
                ReadCancelsWhileStreaming(kind));
        }

        runner.Test("live: CancelPendingFlush from another thread, 1,000 times at random, while the server streams to a client that reads with pauses: every cancel is answered by one flush, and every byte arrives once, in order", () =>
            FlushCancelsWhileStreaming());

        runner.Test("live: 16 flushes parked on a stalled client, each ended by CancelPendingFlush or its token, from the test's thread or the reactor's: each ends within 3 s, the next waits for its send, and every byte arrives once, in order", () =>
            FlushRounds());

        foreach (string kind in ReadKinds)
        {
            runner.Test($"live: {kind} from another thread while the connection is between two reactors ends the read on the one it comes to, once that one runs", () =>
                ReadCanceledInTransit(kind));
        }

        foreach (string kind in ReadKinds)
        {
            runner.Test($"live: {kind} from another thread, 500 times, while the connection is moved between two reactors every millisecond: each ends a read", () =>
                ReadCancelsWhileShuffled(kind));
        }
    }

    // ---- reads racing bytes that arrive -----------------------------------------------------------------------------

    private const long StreamTotal = 16L << 20;

    private static void ReadCancelsWhileStreaming(string kind)
    {
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var allRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var target = new TaskCompletionSource<TcpConnectionPipeReader?>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var ended = new SemaphoreSlim(0);
        var tokens = new TokenBox();

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            bool real = false;
            long pos = 0;
            if (kind == "stream token")
            {
                var stream = new TcpConnectionStream(conn);
                try
                {
                    var buffer = new byte[16 * 1024];
                    int n = await stream.ReadAsync(buffer);
                    if (n == 0)
                    {
                        return;   // the harness's listen probe
                    }
                    real = true;
                    if (!Check(buffer.AsSpan(0, n), ref pos, out long wrong))
                    {
                        outcome.TrySetResult($"byte {wrong} came wrong");
                        return;
                    }
                    target.TrySetResult(null);

                    for (int i = 0; ; i++)
                    {
                        if ((i & 1) == 1)
                        {
                            await Task.Yield();   // every other read made off the reactor
                        }
                        try
                        {
                            n = await stream.ReadAsync(buffer, tokens.Current);
                        }
                        catch (OperationCanceledException)
                        {
                            n = -1;
                        }
                        if (tokens.TakeCanceled())
                        {
                            ended.Release();   // a read that took bytes ended too: they came first
                        }
                        if (n == 0)
                        {
                            break;
                        }
                        if (n > 0 && !Check(buffer.AsSpan(0, n), ref pos, out wrong))
                        {
                            outcome.TrySetResult($"byte {wrong} came wrong");
                            return;
                        }
                        if (pos == StreamTotal)
                        {
                            allRead.TrySetResult();
                        }
                    }
                    outcome.TrySetResult($"read {pos} bytes");
                }
                catch (Exception e) when (real)
                {
                    outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message} at byte {pos}");
                }
                finally
                {
                    stream.Dispose();
                    conn.DecRef();
                }
                return;
            }

            var reader = new TcpConnectionPipeReader(conn);
            try
            {
                ReadResult first = await reader.ReadAsync();
                if (first.Buffer.IsEmpty && first.IsCompleted)
                {
                    return;   // the harness's listen probe
                }
                real = true;
                target.TrySetResult(reader);

                ReadResult read = first;
                for (int i = 0; ; i++)
                {
                    if (!Check(read.Buffer, ref pos, out long wrong))
                    {
                        outcome.TrySetResult($"byte {wrong} came wrong");
                        return;
                    }
                    reader.AdvanceTo(read.Buffer.End);
                    if (pos == StreamTotal)
                    {
                        allRead.TrySetResult();
                    }
                    if (kind == "CancelPendingRead" && read.IsCanceled)
                    {
                        ended.Release();
                    }
                    if (read.IsCompleted)
                    {
                        break;
                    }

                    if ((i & 1) == 1)
                    {
                        await Task.Yield();
                    }
                    if (kind == "CancelPendingRead")
                    {
                        read = await reader.ReadAsync();
                        continue;
                    }

                    while (true)
                    {
                        bool canceled = false;
                        try
                        {
                            read = await reader.ReadAsync(tokens.Current);
                        }
                        catch (OperationCanceledException)
                        {
                            canceled = true;
                        }
                        if (tokens.TakeCanceled())
                        {
                            ended.Release();
                        }
                        if (!canceled)
                        {
                            break;
                        }
                    }
                }
                outcome.TrySetResult($"read {pos} bytes");
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message} at byte {pos}");
            }
            finally
            {
                reader.Complete();
                conn.DecRef();
            }
        }, Config()).Port;

        var faults = new ConcurrentQueue<string>();
        using var closeNow = new ManualResetEventSlim();
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        client.Connect(IPAddress.Loopback, port);
        Thread streamer = StartStreamer(client, StreamTotal, closeNow, faults);
        try
        {
            Assert.True(target.Task.Wait(10_000), "the handler never read the client's first bytes");
            TcpConnectionPipeReader? reader = target.Task.Result;
            void Cancel()
            {
                if (kind == "CancelPendingRead")
                {
                    reader!.CancelPendingRead();
                }
                else
                {
                    tokens.Cancel();
                }
            }

            var random = new Random(712);
            int during = 0;
            while (!allRead.Task.IsCompleted && !outcome.Task.IsCompleted)
            {
                Thread.SpinWait(random.Next(0, 4_000));
                Cancel();
                during++;
                Assert.True(ended.Wait(5_000), $"cancel {during}, while bytes flow, never ended a read{(outcome.Task.IsCompleted ? ": " + outcome.Task.Result : "")}");
            }

            // The peer is quiet now: only the wake can end a read.
            for (int round = 0; round < 50 && !outcome.Task.IsCompleted; round++)
            {
                Thread.SpinWait(random.Next(0, 40_000));
                Cancel();
                Assert.True(ended.Wait(5_000), $"cancel {round} on the quiet peer never ended a read{(outcome.Task.IsCompleted ? ": " + outcome.Task.Result : "")}");
            }

            closeNow.Set();
            Assert.True(outcome.Task.Wait(10_000), "the handler never reported");
            Assert.True(faults.IsEmpty, string.Join("; ", faults));
            Assert.Equal($"read {StreamTotal} bytes", outcome.Task.Result);
            Assert.True(during > 10, $"only {during} cancels landed while bytes flowed");
        }
        finally
        {
            closeNow.Set();
            streamer.Join(10_000);
        }
    }

    /// <summary>
    /// The token the handler's next read takes, and the test's cancel of it, under one lock: a cancel is either seen by the
    /// read that ends, or lands on the token of the next one.
    /// </summary>
    private sealed class TokenBox
    {
        private readonly object _gate = new();
        private CancellationTokenSource _current = new();

        public CancellationToken Current
        {
            get
            {
                lock (_gate)
                {
                    return _current.Token;
                }
            }
        }

        public void Cancel()
        {
            lock (_gate)
            {
                _current.Cancel();
            }
        }

        // Whether the token is canceled; the next read then gets a fresh one.
        public bool TakeCanceled()
        {
            lock (_gate)
            {
                if (!_current.IsCancellationRequested)
                {
                    return false;
                }
                _current = new CancellationTokenSource();
                return true;
            }
        }
    }

    // Sends the pattern in random chunks with pauses, then waits for closeWhen and closes.
    private static Thread StartStreamer(Socket client, long total, ManualResetEventSlim closeWhen, ConcurrentQueue<string> faults)
    {
        var thread = new Thread(() =>
        {
            try
            {
                var random = new Random(7120);
                var chunk = new byte[64 * 1024];
                long pos = 0;
                while (pos < total)
                {
                    int n = (int)Math.Min(random.Next(1, chunk.Length + 1), total - pos);
                    for (int j = 0; j < n; j++)
                    {
                        chunk[j] = At(pos + j);
                    }
                    int sent = 0;
                    while (sent < n)
                    {
                        sent += client.Send(chunk, sent, n - sent, SocketFlags.None);
                    }
                    pos += n;
                    int pause = random.Next(100);
                    if (pause < 30)
                    {
                        Thread.SpinWait(random.Next(0, 2_000));
                    }
                    else if (pause < 32)
                    {
                        Thread.Sleep(1);
                    }
                }
                closeWhen.Wait();
                client.Shutdown(SocketShutdown.Both);
            }
            catch (Exception e)
            {
                faults.Enqueue($"client: {e.GetType().Name}: {e.Message}");
            }
        }) { IsBackground = true, Name = "live-streamer" };
        thread.Start();
        return thread;
    }

    // ---- flushes racing sends that complete --------------------------------------------------------------------------

    private static void FlushCancelsWhileStreaming()
    {
        const int Rounds = 1_000;
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var target = new TaskCompletionSource<TcpConnectionPipeWriter>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var ended = new SemaphoreSlim(0);
        int cancellerDone = 0;
        int canceledResults = 0;

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var writer = new TcpConnectionPipeWriter(conn);
            bool real = false;
            long pos = 0;
            try
            {
                if (!await Asked(conn))
                {
                    return;   // the harness's listen probe
                }
                real = true;
                target.TrySetResult(writer);

                var random = new Random(712);
                var chunk = new byte[64 * 1024];
                for (int i = 0; Volatile.Read(ref cancellerDone) == 0; i++)
                {
                    int n = random.Next(1, chunk.Length + 1);
                    for (int j = 0; j < n; j++)
                    {
                        chunk[j] = At(pos + j);
                    }
                    writer.Write(chunk.AsSpan(0, n));   // taken: the last round's flushes ended with one not canceled
                    pos += n;
                    if ((i & 1) == 1)
                    {
                        await Task.Yield();   // every other round flushed off the reactor
                    }

                    // Until a flush is not canceled: one canceled at once leaves its bytes staged for the next, and one whose
                    // caller was let go leaves its send for the next to wait for.
                    while ((await writer.FlushAsync()).IsCanceled)
                    {
                        canceledResults++;
                        ended.Release();
                    }
                }

                outcome.TrySetResult($"wrote {pos}");
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message} at byte {pos}");
            }
            finally
            {
                writer.Complete();
                conn.DecRef();
            }
        }, Config()).Port;

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveBufferSize = 64 * 1024, ReceiveTimeout = 30_000 };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);

        long received = 0;
        string? wrongAt = null;
        var reading = new Thread(() =>
        {
            var random = new Random(71);
            var buffer = new byte[16 * 1024];
            try
            {
                while (true)
                {
                    int n = client.Receive(buffer);
                    if (n == 0)
                    {
                        return;
                    }
                    for (int i = 0; i < n; i++, received++)
                    {
                        if (buffer[i] != At(received))
                        {
                            wrongAt ??= $"byte {received} came wrong";
                            return;
                        }
                    }
                    if (random.Next(64) == 0)
                    {
                        Thread.Sleep(random.Next(1, 4));   // a pause: the flush in flight waits on the window
                    }
                }
            }
            catch (Exception e)
            {
                wrongAt ??= $"client: {e.GetType().Name}: {e.Message}";
            }
        }) { IsBackground = true };
        reading.Start();

        Assert.True(target.Task.Wait(10_000), "the handler never started writing");
        TcpConnectionPipeWriter writer = target.Task.Result;
        var random = new Random(712);
        for (int round = 0; round < Rounds && !outcome.Task.IsCompleted; round++)
        {
            Thread.SpinWait(random.Next(0, 20_000));
            writer.CancelPendingFlush();
            Assert.True(ended.Wait(5_000), $"round {round}: the cancel was never answered by a flush{(outcome.Task.IsCompleted ? ": " + outcome.Task.Result : "")}");
        }
        Volatile.Write(ref cancellerDone, 1);

        Assert.True(outcome.Task.Wait(30_000), "the handler never reported");
        Assert.True(reading.Join(30_000), "the client never saw the end");
        Assert.True(wrongAt is null, wrongAt ?? "");
        Assert.Equal($"wrote {received}", outcome.Task.Result);
        Assert.Equal(Rounds, canceledResults);
    }

    private static void FlushRounds()
    {
        const int Rounds = 16;
        const int RoundBytes = 16 << 20;
        var started = new BlockingCollection<(TcpConnectionPipeWriter Writer, TcpConnection Conn, CancellationTokenSource Cts, Task<string> Ended)>();
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        (int port, Reactor reactor, _) = TestServer.StartConfigured(async (_, conn) =>
        {
            var writer = new TcpConnectionPipeWriter(conn);
            bool real = false;
            long pos = 0;
            try
            {
                if (!await Asked(conn))
                {
                    return;   // the harness's listen probe
                }
                real = true;

                var body = new byte[RoundBytes];
                for (int round = 0; round < Rounds; round++)
                {
                    for (int i = 0; i < body.Length; i++)
                    {
                        body[i] = At(pos + i);
                    }
                    writer.Write(body);
                    pos += body.Length;

                    using var cts = new CancellationTokenSource();
                    bool token = (round & 1) == 1;
                    Task<string> ended = Describe(writer.FlushAsync(token ? cts.Token : default).AsTask());
                    started.Add((writer, conn, cts, ended));
                    await ended;

                    // Its caller was let go with the send still going: this waits for it while the client drains the round.
                    FlushResult sent = await writer.FlushAsync();
                    if (sent.IsCanceled)
                    {
                        outcome.TrySetResult($"round {round}: the flush waiting for the send was canceled");
                        return;
                    }
                }

                writer.Write("tail"u8);
                FlushResult tail = await writer.FlushAsync();
                outcome.TrySetResult($"tail canceled {tail.IsCanceled}");
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message} at byte {pos}");
            }
            finally
            {
                writer.Complete();
                conn.DecRef();
            }
        }, Config());

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveBufferSize = 4096, ReceiveTimeout = 30_000 };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);

        long got = 0;
        var buffer = new byte[64 * 1024];
        for (int round = 0; round < Rounds; round++)
        {
            Assert.True(started.TryTake(out var flush, 30_000), $"round {round}: the handler never flushed{(outcome.Task.IsCompleted ? ": " + outcome.Task.Result : "")}");
            Assert.True(SpinWait.SpinUntil(() => Moves.FlushOutstandingOf(flush.Conn), 5_000), $"round {round}: no flush outstanding");
            Thread.Sleep(50);   // with the kernel by now, waiting on the window
            Assert.True(!flush.Ended.IsCompleted, $"round {round}: the flush ended before it was canceled: {(flush.Ended.IsCompleted ? flush.Ended.Result : "")}");

            bool token = (round & 1) == 1;
            bool fromReactor = (round & 2) == 2;
            Action cancel = token ? flush.Cts.Cancel : flush.Writer.CancelPendingFlush;
            if (fromReactor)
            {
                reactor.ScheduleOnReactor(static c => ((Action)c!)(), cancel);
            }
            else
            {
                cancel();
            }

            Assert.True(flush.Ended.Wait(3_000), $"round {round} ({(token ? "token" : "CancelPendingFlush")}, from {(fromReactor ? "the reactor" : "the test's thread")}): the flush was still waiting 3 s after its cancel");
            Assert.Equal(token ? "OperationCanceledException" : "canceled True", flush.Ended.Result);

            long until = (long)(round + 1) * RoundBytes;
            while (got < until)
            {
                int n = client.Receive(buffer, 0, (int)Math.Min(buffer.Length, until - got), SocketFlags.None);
                Assert.True(n > 0, $"round {round}: closed after {got} bytes");
                for (int i = 0; i < n; i++, got++)
                {
                    Assert.True(buffer[i] == At(got), $"byte {got} came wrong");
                }
            }
        }

        var tail = new MemoryStream();
        int m;
        while ((m = client.Receive(buffer)) > 0)
        {
            tail.Write(buffer, 0, m);
        }
        Assert.True(outcome.Task.Wait(10_000), "the handler never reported");
        Assert.Equal("tail canceled False", outcome.Task.Result);
        Assert.Equal("tail", Encoding.ASCII.GetString(tail.ToArray()));
        Assert.Equal((long)Rounds * RoundBytes, got);
    }

    private static async Task<string> Describe(Task<FlushResult> flush)
    {
        try
        {
            FlushResult result = await flush;
            return $"canceled {result.IsCanceled}";
        }
        catch (OperationCanceledException)
        {
            return "OperationCanceledException";
        }
        catch (Exception e)
        {
            return $"{e.GetType().Name}: {e.Message}";
        }
    }

    // ---- reads canceled on a connection that moves --------------------------------------------------------------------

    private static void ReadCanceledInTransit(string kind)
    {
        // One of each per connection: Connect drops the clients the kernel gave the other reactor, and their handlers run too.
        var outcomes = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>>();
        var cancels = new ConcurrentDictionary<TcpConnection, Action>();
        TaskCompletionSource<string> OutcomeOf(TcpConnection conn)
            => outcomes.GetOrAdd(conn, static _ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously));

        using var fleet = new MoveFleet(2, conn => OneCanceledRead(conn, kind, cancels, OutcomeOf(conn)));
        (Socket _, TcpConnection conn) = fleet.Connect();
        Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && cancels.ContainsKey(conn), 5_000), "the handler never got to wait");

        using (Moves.Hold(fleet.B))
        {
            Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
            Moves.WaitFor(conn, Moves.Given);
            cancels[conn]();   // the test's thread, while the connection is in no reactor's table
            Thread.Sleep(100);
            Task<string> early = OutcomeOf(conn).Task;
            Assert.True(!early.IsCompleted, $"the read ended while the reactor it is going to was held: {(early.IsCompleted ? early.Result : "")}");
        }

        Task<string> outcome = OutcomeOf(conn).Task;
        Assert.True(outcome.Wait(3_000), $"the read was still parked 3 s after the reactor it went to was let go: {Moves.Describe(conn)}");
        Assert.Equal(kind == "CancelPendingRead"
            ? $"canceled True, 0 bytes, on reactor {fleet.B.ShardIndex}"
            : $"OperationCanceledException, on reactor {fleet.B.ShardIndex}", outcome.Result);
    }

    private static async Task OneCanceledRead(TcpConnection conn, string kind, ConcurrentDictionary<TcpConnection, Action> cancels,
        TaskCompletionSource<string> outcome)
    {
        using var cts = new CancellationTokenSource();
        TcpConnectionPipeReader? reader = kind == "stream token" ? null : new TcpConnectionPipeReader(conn);
        TcpConnectionStream? stream = kind == "stream token" ? new TcpConnectionStream(conn) : null;
        cancels[conn] = kind == "CancelPendingRead" ? reader!.CancelPendingRead : cts.Cancel;
        try
        {
            if (stream is not null)
            {
                int n = await stream.ReadAsync(new byte[16], cts.Token);
                outcome.TrySetResult($"returned {n}, on reactor {Reactor.Current?.ShardIndex}");
            }
            else
            {
                ReadResult read = await reader!.ReadAsync(kind == "pipe token" ? cts.Token : default);
                outcome.TrySetResult($"canceled {read.IsCanceled}, {read.Buffer.Length} bytes, on reactor {Reactor.Current?.ShardIndex}");
                reader.AdvanceTo(read.Buffer.End);
            }
        }
        catch (OperationCanceledException)
        {
            outcome.TrySetResult($"OperationCanceledException, on reactor {Reactor.Current?.ShardIndex}");
        }
        catch (Exception e)
        {
            outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
        }
        finally
        {
            reader?.Complete();
            stream?.Dispose();
            conn.DecRef();
        }
    }

    private static void ReadCancelsWhileShuffled(string kind)
    {
        const int Rounds = 500;
        var targets = new ConcurrentDictionary<TcpConnection, (TcpConnectionPipeReader? Reader, TokenBox Tokens)>();
        var faults = new ConcurrentQueue<string>();
        using var ended = new SemaphoreSlim(0);

        using var fleet = new MoveFleet(2, async conn =>
        {
            var tokens = new TokenBox();
            if (kind == "stream token")
            {
                var stream = new TcpConnectionStream(conn);
                targets[conn] = (null, tokens);
                try
                {
                    var buffer = new byte[64];
                    for (int i = 0; ; i++)
                    {
                        if ((i & 1) == 1)
                        {
                            await Task.Yield();
                        }
                        int n;
                        try
                        {
                            n = await stream.ReadAsync(buffer, tokens.Current);
                        }
                        catch (OperationCanceledException)
                        {
                            n = -1;
                        }
                        if (tokens.TakeCanceled())
                        {
                            ended.Release();
                        }
                        if (n == 0)
                        {
                            return;
                        }
                    }
                }
                catch (Exception e)
                {
                    faults.Enqueue($"{e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    stream.Dispose();
                    conn.DecRef();
                }
                return;
            }

            var reader = new TcpConnectionPipeReader(conn);
            targets[conn] = (reader, tokens);
            try
            {
                for (int i = 0; ; i++)
                {
                    if ((i & 1) == 1)
                    {
                        await Task.Yield();
                    }
                    ReadResult read;
                    try
                    {
                        read = await reader.ReadAsync(kind == "pipe token" ? tokens.Current : default);
                    }
                    catch (OperationCanceledException)
                    {
                        if (tokens.TakeCanceled())
                        {
                            ended.Release();
                        }
                        continue;
                    }
                    reader.AdvanceTo(read.Buffer.End);
                    if (read.IsCompleted)
                    {
                        return;
                    }
                    if (read.IsCanceled || tokens.TakeCanceled())
                    {
                        ended.Release();
                    }
                }
            }
            catch (Exception e)
            {
                faults.Enqueue($"{e.GetType().Name}: {e.Message}");
            }
            finally
            {
                reader.Complete();
                conn.DecRef();
            }
        });

        (Socket _, TcpConnection conn) = fleet.Connect();
        Assert.True(SpinWait.SpinUntil(() => targets.ContainsKey(conn) && Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");
        (TcpConnectionPipeReader? reader, TokenBox box) = targets[conn];

        long made;
        using (var shuffle = new Moves.Shuffle(fleet.Reactors, everyMs: 1))
        {
            var random = new Random(712);
            for (int round = 0; round < Rounds; round++)
            {
                Thread.SpinWait(random.Next(0, 20_000));
                if (kind == "CancelPendingRead")
                {
                    reader!.CancelPendingRead();
                }
                else
                {
                    box.Cancel();
                }
                Assert.True(ended.Wait(5_000), $"round {round}: the cancel never ended a read: {Moves.Describe(conn)}; {string.Join("; ", faults)}");
            }
            made = shuffle.Made;
        }

        Assert.True(faults.IsEmpty, string.Join("; ", faults));
        Assert.True(made > 50, $"only {made} moves were made");
    }

    // ---- shared -----------------------------------------------------------------------------------------------------

    private static byte At(long position) => (byte)((position * 31) ^ (position >> 13));

    private static bool Check(ReadOnlySpan<byte> span, ref long pos, out long wrong)
    {
        for (int i = 0; i < span.Length; i++, pos++)
        {
            if (span[i] != At(pos))
            {
                wrong = pos;
                return false;
            }
        }
        wrong = -1;
        return true;
    }

    private static bool Check(in ReadOnlySequence<byte> buffer, ref long pos, out long wrong)
    {
        foreach (ReadOnlyMemory<byte> segment in buffer)
        {
            if (!Check(segment.Span, ref pos, out wrong))
            {
                return false;
            }
        }
        wrong = -1;
        return true;
    }

    // Whether the first read brought bytes - the readiness probe's brings none.
    private static async Task<bool> Asked(TcpConnection conn)
    {
        RecvSnapshot snapshot = await conn.ReadAsync();
        bool asked = false;
        while (conn.TryGetItem(snapshot, out ioxide.utils.SpscRecvRing.Item item))
        {
            if (item.HasBuffer)
            {
                asked = true;
                conn.ReturnBuffer(in item);
            }
        }
        return asked;
    }

    private static ServerConfig Config() => new()
    {
        RecvBufferSize = 4096, RecvSlots = 64,
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
    };
}
