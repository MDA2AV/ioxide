using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Text;
using ioxide;
using ioxide.http2;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// The HTTP/2 stack over connections that move (TcpOptions.Rebalance), for what MoveHttp2Tests and
/// MoveWrappedHttp2Tests leave out: over a pipe of another kind than ioxide's (the application's own around ours) the
/// stack given no host stays on the reactor it began on, so flow control (responses past the peer's windows, uploads whose
/// credit goes back as the handler reads) crosses between that reactor and the connection's on every frame; and what a stop
/// of one reactor does to a stack whose connection has left it, or that left with its connection. MoveHttp2GivenHostTests
/// has the stack given the connection's host, which follows it.
/// </summary>
internal static class MoveHttp2OverPipesTests
{
    private enum Shape
    {
        Big,        // a whole response, larger than the peer's stream window: the rest waits for credit (ParkRest)
        Streamed,   // a response written through the writer in chunks, each flushed: the writer waits for credit
        Echo,       // the request body read through the body reader and written back as it comes
    }

    /// <summary>
    /// A pipe of another kind than ioxide's two, the application's own around ours, as one that counts or logs would be:
    /// the stack can't see the connection under it.
    /// </summary>
    private sealed class Around(IDuplexPipe inner) : IDuplexPipe
    {
        public PipeReader Input => inner.Input;
        public PipeWriter Output => inner.Output;
    }

    public static void Register(Runner runner)
    {
        RegisterPipeWriter(runner);
        const string stack = "http2";
        foreach (Shape shape in Enum.GetValues<Shape>())
        {
            // A recv queue no peer can fill here (RecvQueueEntries 4096): what else crosses between the stack's reactor and
            // the connection's. With a queue of 64, the managed stack's echo fails: see the reproduction below.
            runner.Test($"move h2 ({stack}, over a pipe around ours): {Describe(shape)} while the connection is moved all the time (a deep recv queue)", () =>
                FlowControlUnderShuffle(shape, moves: true, queue: 4096));
        }
        runner.Test($"move h2 ({stack}, over a pipe around ours): control: {Describe(Shape.Echo)} without Rebalance", () =>
            FlowControlUnderShuffle(Shape.Echo, moves: false, queue: 64));

        runner.Test($"move h2 ({stack}, over a pipe around ours): requests are dispatched on the reactor the stack began on, wherever the connection is", () =>
            StaysWhereItBegan());

        runner.Test($"move h2 ({stack}, over a pipe around ours): the reactor the stack began on stops while its connection is on another: what becomes of the next request", () =>
            BeganOnStops());

        foreach (Ours ours in Enum.GetValues<Ours>())
        {
            runner.Test($"move h2 ({stack}, {Describe(ours)}): the reactor it was accepted on stops once it has left: its requests are still answered, from where it is", () =>
                AcceptedOnStops(ours));
            if (ours != Ours.Connection)
            {
                foreach (Shape shape in new[] { Shape.Big, Shape.Streamed })
                {
                    runner.Test($"move h2 ({stack}, {Describe(ours)}): {Describe(shape)} while the connection is moved all the time", () =>
                        OursUnderShuffle(ours, shape));
                }
            }
        }

        // Frames that no window bounds, PINGs here, each its own delivery.
        runner.Test($"move h2 ({stack}, over ours): control: PINGs sent one by one while the reactor the stack and its connection are on is busy are all answered", () =>
            PingsWhileStackBusy(follows: true, pinned: false));
        runner.Test($"move h2 ({stack}, over a pipe around ours, connection pinned): control: PINGs sent one by one while the reactor the stack is on is busy are all answered", () =>
            PingsWhileStackBusy(follows: false, pinned: true));

        // Unpinned, the connection's reactor receives while the stack's is busy, whatever the protocol's windows: once
        // RecvQueuePauseAt deliveries are queued its recv pauses, and the client waits under TCP's flow control.
        runner.Test($"move h2 ({stack}, over a pipe around ours): PINGs sent one by one while the reactor the stack began on is busy, its connection on another, are all answered", () =>
            PingsWhileStackBusy(follows: false, pinned: false));

        // While the reactor the stack runs on is busy, uploads go on arriving. The controls: the stack follows the connection
        // (ioxide's pipe), or the connection is pinned to the stack's reactor; either way the busy reactor's thread is the one
        // that would receive, so what the peer sends waits in the socket, under TCP's flow control.
        runner.Test($"move h2 ({stack}, over ours): control: uploads sent while the reactor the stack and its connection are on is busy all arrive", () =>
            UploadsWhileStackBusy(foreign: false, pinned: false));
        runner.Test($"move h2 ({stack}, over a pipe around ours, connection pinned): control: uploads sent while the reactor the stack is on is busy all arrive", () =>
            UploadsWhileStackBusy(foreign: true, pinned: true));

        // Unpinned, the stack reads through a hop to its reactor, and the connection's goes on receiving until the pause.
        runner.Test($"move h2 ({stack}, over a pipe around ours): uploads sent while the reactor the stack began on is busy, its connection on another, all arrive", () =>
            UploadsWhileStackBusy(foreign: true, pinned: false));
    }

    /// <summary>
    /// Found by chance rather than by construction, so not in the suite: the echo under Moves.Shuffle with a recv queue of 64,
    /// whose 32 entries past the pause are fewer than one batch of a fast upload's completions: the batch that pauses the recv
    /// overflows it. With the default queue (128) it passes. A runner of one's own registers these to look at it.
    /// </summary>
    public static void RegisterDiagnostics(Runner runner)
    {
        const string stack = "http2";
        runner.Test($"move h2 diagnostic ({stack}, over a pipe around ours): {Describe(Shape.Echo)} while the connection is moved all the time (a recv queue of 64)", () =>
            FlowControlUnderShuffle(Shape.Echo, moves: true, queue: 64));
    }

    /// <summary>What a stack that follows its connection is given.</summary>
    private enum Ours { Connection, Pipe, Tls }

    private static string Describe(Ours ours) => ours switch
    {
        Ours.Connection => "given the connection",
        Ours.Pipe => "over ours",
        _ => "over our TLS pipe",
    };

    private static string Describe(Shape shape) => shape switch
    {
        Shape.Big => "whole responses past the stream window come back whole",
        Shape.Streamed => "streamed responses past the stream window come back whole",
        _ => "uploads echoed from the thread pool come back whole",
    };

    // ---- the fleets ----------------------------------------------------------------------------------------------------

    /// <summary>A fleet whose connections each carry an HTTP/2 stack over a pipe of another kind.</summary>
    private static MoveFleet ForeignFleet(int reactors, Func<IDuplexPipe, Task> serve, Action<TcpConnection, Reactor?>? began = null,
        bool moves = true, ServerConfig? config = null, Action<TcpConnection>? ending = null)
    {
        return new MoveFleet(reactors, async conn =>
        {
            try
            {
                IDuplexPipe pipe = new Around(new TcpConnectionDualPipe(conn));
                began?.Invoke(conn, Reactor.Current);   // where RunAsync begins, and with it the stack
                await serve(pipe);
            }
            finally
            {
                ending?.Invoke(conn);   // before the connection can be recycled, which clears what it knew
            }
        }, config, moves: moves);
    }

    private static HttpClient H2Client(int port, bool tls) => new(new SocketsHttpHandler
    {
        SslOptions = new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = (_, _, _, _) => true },
    })
    {
        BaseAddress = new Uri($"{(tls ? "https" : "http")}://127.0.0.1:{port}"),
        DefaultRequestVersion = HttpVersion.Version20,
        DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        Timeout = TimeSpan.FromSeconds(20),
    };

    // ---- what the stacks serve -----------------------------------------------------------------------------------------

    private static int LengthOf(string path) => 90_000 + (Math.Abs(path.GetHashCode()) % 5) * 41_000;

    private static byte[] Body(string path, int length)
    {
        var bytes = new byte[length];
        int seed = path.Length * 7;
        for (int i = 0; i < length; i++)
        {
            bytes[i] = (byte)((i * 31) + (i >> 9) + seed);
        }
        return bytes;
    }

    private static string PathOf(ReadOnlyMemory<byte> path) => Encoding.ASCII.GetString(path.Span);

    // On the reactor serving the stack (a timer of it), or off it (the thread pool), by the path.
    private static async ValueTask Wait(string path)
    {
        if (path.Length % 2 == 0)
        {
            await new RingTimer(Reactor.Current!).DelayAsync(1);
        }
        else
        {
            await Task.Delay(1).ConfigureAwait(false);
        }
    }

    private static Task Serve(IDuplexPipe pipe, Shape shape)
    {
        var h2 = new Http2Connection(pipe);
        return shape switch
        {
            Shape.Big => h2.RunAsync(async request =>
            {
                string path = PathOf(request.Path);
                await Wait(path);
                return new Http2Response { Body = Body(path, LengthOf(path)) };
            }),
            Shape.Streamed => h2.RunAsync(async (request, writer) =>
            {
                string path = PathOf(request.Path);
                writer.WriteHeaders(new Http2Response { Status = 200 });
                await StreamOut(path, writer, writer.FlushAsync);
            }),
            _ => h2.RunAsync((_, body, writer) => Echo(body.ReadAsync, () => writer.WriteHeaders(new Http2Response { Status = 200 }), writer, writer.FlushAsync)),
        };
    }

    private static async ValueTask StreamOut(string path, IBufferWriter<byte> writer, Func<ValueTask<FlushResult>> flush)
    {
        byte[] body = Body(path, LengthOf(path));
        for (int at = 0; at < body.Length;)
        {
            int n = Math.Min(16 * 1024, body.Length - at);
            writer.Write(body.AsSpan(at, n));
            at += n;
            if ((await flush()).IsCompleted)
            {
                return;
            }
            if (at % (48 * 1024) == 0)
            {
                await Wait(path);
            }
        }
    }

    private static async ValueTask Echo(Func<ValueTask<ReadOnlyMemory<byte>>> read, Action headers, IBufferWriter<byte> writer,
        Func<ValueTask<FlushResult>> flush)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);   // off the reactor, on the thread pool
        headers();
        while (true)
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
            ReadOnlyMemory<byte> chunk = await read();
            if (chunk.IsEmpty)
            {
                return;
            }
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
            writer.Write(chunk.Span);
            if ((await flush()).IsCompleted)
            {
                return;
            }
        }
    }

    // HttpClient sends a ByteArrayContent whole before it reads the response, which stalls an echo past its receive window.
    private sealed class DuplexContent(byte[] bytes, int chunk = 8 * 1024) : HttpContent
    {
        protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            for (int from = 0; from < bytes.Length; from += chunk)
            {
                await stream.WriteAsync(bytes.AsMemory(from, Math.Min(chunk, bytes.Length - from)));
                await stream.FlushAsync();
            }
        }

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }
    }

    // ---- the tests -----------------------------------------------------------------------------------------------------

    // The recv pauses at half the queue and resumes at a quarter: a deep queue never pauses.
    private static void FlowControlUnderShuffle(Shape shape, bool moves, int queue)
    {
        ServerConfig config = MoveFleet.Shared(new TcpOptions
        {
            WriteSlabSize = 4096, PoolMax = 64, RecvQueueEntries = queue, RecvQueuePauseAt = queue / 2, RecvQueueResumeAt = queue / 4,
        });
        using var fleet = ForeignFleet(3, pipe => Serve(pipe, shape), moves: moves, config: config);
        RequestsUnderShuffle(fleet, shape, moves, tls: false);
    }

    // A stack that follows its connection, with the default recv queue: whole responses past the window go out through
    // ParkRest and CompleteParkedAsync, whose tail touches the connection's tables after an await.
    private static void OursUnderShuffle(Ours ours, Shape shape)
    {
        var services = new ioxide.tls.TlsService[3];
        using var fleet = new MoveFleet(3, async conn =>
        {
            switch (ours)
            {
                case Ours.Connection:
                    await Serve(new TcpConnectionDualPipe(conn), shape);   // as new Http2Connection(conn) does
                    break;
                case Ours.Pipe:
                    await Serve(new TcpConnectionDualPipe(conn), shape);
                    break;
                default:
                    await using (var tls = new ioxide.tls.TlsConnectionDualPipe(conn, await services[Reactor.Current!.ShardIndex].AcceptAsync(conn)))
                    {
                        await Serve(tls, shape);
                    }
                    break;
            }
        }, null, ours == Ours.Tls ? (i, reactor) => services[i] = ioxide.tls.TlsService.Start(reactor, TlsOptions()) : null);
        RequestsUnderShuffle(fleet, shape, moves: true, tls: ours == Ours.Tls);
    }

    private static void RequestsUnderShuffle(MoveFleet fleet, Shape shape, bool moves, bool tls)
    {
        using HttpClient client = H2Client(fleet.Port, tls);
        using var shuffle = new Moves.Shuffle(moves ? fleet.Reactors : []);

        int done = 0, failed = 0;
        string first = "";
        int callers = shape == Shape.Echo ? 4 : 8;
        int each = shape == Shape.Echo ? 6 : 12;
        Task[] running = Enumerable.Range(0, callers).Select(i => Task.Run(async () =>
        {
            for (int n = 0; n < each; n++)
            {
                string path = $"/{i}/{n}/{new string('x', n % 3)}";
                try
                {
                    if (shape == Shape.Echo)
                    {
                        byte[] upload = Body(path, 200_000 + n * 50_000);
                        using var content = new DuplexContent(upload);
                        using HttpResponseMessage response = await client.PostAsync(path, content);
                        byte[] back = await response.Content.ReadAsByteArrayAsync();
                        Assert.True(back.AsSpan().SequenceEqual(upload), $"{path}: {back.Length} of {upload.Length} bytes came back, the same up to {upload.AsSpan().CommonPrefixLength(back)}");
                    }
                    else
                    {
                        byte[] expected = Body(path, LengthOf(path));
                        byte[] back = await client.GetByteArrayAsync(path);
                        Assert.True(back.AsSpan().SequenceEqual(expected), $"{path}: {back.Length} of {expected.Length} bytes, the same up to {expected.AsSpan().CommonPrefixLength(back)}");
                    }
                    Interlocked.Increment(ref done);
                }
                catch (Exception e)
                {
                    if (Interlocked.Increment(ref failed) == 1)
                    {
                        first = $"{path}: {e.GetType().Name}: {e.Message}";
                        string all = e.ToString();
                        Console.WriteLine($"   first failure: {all[..Math.Min(2500, all.Length)]}");
                    }
                    return;
                }
            }
        })).ToArray();
        bool finished = Task.WaitAll(running, 90_000);
        Console.WriteLine($"   {done} answered, {failed} of {callers} callers gave up ({first}), {shuffle.Made} moves");
        Assert.True(finished, $"a caller never finished: {done} answered, {shuffle.Made} moves");
        Assert.True(failed == 0, $"{failed} callers gave up, the first with {first}");
        Assert.True(!moves || shuffle.Made > 5, $"only {shuffle.Made} moves");
    }

    private static string Get(HttpClient client, string path)
    {
        Task<string> answer = client.GetStringAsync(path);
        Assert.True(answer.Wait(20_000), $"{path} was never answered");
        return answer.Result;
    }

    // The docs: over a pipe of another kind the stack stays on the reactor it began on; what it reads and flushes crosses
    // to the connection's.
    private static void StaysWhereItBegan()
    {
        Reactor? beganOn = null;
        using var fleet = ForeignFleet(2, pipe => new Http2Connection(pipe).RunAsync(_ => Http2Response.Text($"{Reactor.Current?.ShardIndex}")),
            (_, reactor) => beganOn = reactor);
        using HttpClient client = H2Client(fleet.Port, tls: false);
        string first = Get(client, "/");
        TcpConnection conn = fleet.TakeAccepted();
        Assert.True(beganOn is not null, "the stack began off every reactor");
        Assert.Equal($"{beganOn!.ShardIndex}", first);
        for (int i = 0; i < 6; i++)
        {
            Reactor to = fleet.Reactors[(beganOn.ShardIndex + 1 + i) % 2];
            Moves.To(conn, to);
            Assert.Equal($"{beganOn.ShardIndex}", Get(client, "/"));
        }
    }

    // Over a pipe of another kind the stack is the reactor's it began on, wherever its connection is: once that reactor has
    // stopped, what does the connection, alive on another, do with the next request?
    private static void BeganOnStops()
    {
        Reactor? beganOn = null;
        using var fleet = ForeignFleet(2, pipe => new Http2Connection(pipe).RunAsync(_ => Http2Response.Text($"{Reactor.Current?.ShardIndex}")),
            (_, reactor) => beganOn = reactor);
        using HttpClient client = H2Client(fleet.Port, tls: false);
        Assert.Equal("", Get(client, "/").Trim('0', '1'));
        TcpConnection conn = fleet.TakeAccepted();
        Reactor home = beganOn!;
        Reactor other = fleet.Reactors.Single(r => r != home);
        Moves.To(conn, other);
        Assert.Equal($"{home.ShardIndex}", Get(client, "/"));

        home.Stop();
        Assert.True(fleet.Threads[home.ShardIndex].Join(5_000), "the reactor the stack began on never stopped");
        Assert.True(Moves.IsOn(conn, other), "the connection left the reactor it was on");

        var clock = Stopwatch.StartNew();
        Task<string> next = client.GetStringAsync("/");
        bool ended = ((IAsyncResult)next).AsyncWaitHandle.WaitOne(15_000);
        string outcome = !ended ? "nothing for 15 s"
            : next.IsCompletedSuccessfully ? $"answered \"{next.Result}\""
            : $"failed: {next.Exception!.GetBaseException().GetType().Name}: {next.Exception.GetBaseException().Message}";
        // Answered, it was on a new connection: HttpClient may retry a request whose connection ended before any answer.
        Console.WriteLine($"   after the stop, in {clock.ElapsedMilliseconds} ms: {outcome}; the connection {(conn.IsClosed ? "is closed" : "is open")}");
        Assert.True(ended, "the request after the stop was neither answered nor failed: the connection is left open with nobody serving it");
        client.Dispose();
        MoveFleet.AwaitLive(other, 0);   // the old connection let go of, as any the client opened since
    }

    // Given the connection or ioxide's pipe, the stack follows it: the reactor it was accepted on (and began on) stopping
    // later is nothing to it.
    private static void AcceptedOnStops(Ours ours)
    {
        var services = new ioxide.tls.TlsService[2];
        using var fleet = new MoveFleet(2, async conn =>
        {
            switch (ours)
            {
                case Ours.Connection:
                    await ServeShard(null, conn);
                    break;
                case Ours.Pipe:
                    await ServeShard(new TcpConnectionDualPipe(conn), conn);
                    break;
                default:
                    await using (var tls = new ioxide.tls.TlsConnectionDualPipe(conn, await services[Reactor.Current!.ShardIndex].AcceptAsync(conn)))
                    {
                        await ServeShard(tls, conn);
                    }
                    break;
            }
        }, null, ours == Ours.Tls ? (i, reactor) => services[i] = ioxide.tls.TlsService.Start(reactor, TlsOptions()) : null);
        using HttpClient client = H2Client(fleet.Port, tls: ours == Ours.Tls);
        Get(client, "/");
        TcpConnection conn = fleet.TakeAccepted();
        Reactor home = conn.Reactor;
        Reactor other = fleet.Reactors.Single(r => r != home);
        Moves.To(conn, other);
        Get(client, "/a");

        home.Stop();
        Assert.True(fleet.Threads[home.ShardIndex].Join(5_000), "the reactor it was accepted on never stopped");
        for (int i = 0; i < 20; i++)
        {
            string path = i % 2 == 0 ? "/even" : "/odd";
            Task<string> answer = client.GetStringAsync(path);
            Assert.True(((IAsyncResult)answer).AsyncWaitHandle.WaitOne(10_000), $"request {i} after the stop was never answered");
            Assert.True(answer.IsCompletedSuccessfully, $"request {i} after the stop failed: {answer.Exception?.GetBaseException().Message}");
            Assert.True(answer.Result is "" || answer.Result == $"{other.ShardIndex}", $"request {i} was answered from reactor \"{answer.Result}\"");
        }
    }

    private static Task ServeShard(IDuplexPipe? pipe, TcpConnection conn)
    {
        return (pipe is null ? new Http2Connection(conn) : new Http2Connection(pipe)).RunAsync(async r =>
        {
            await Wait(PathOf(r.Path));
            return Http2Response.Text($"{Reactor.Current?.ShardIndex}");
        });
    }

    private static ioxide.tls.TlsOptions TlsOptions()
    {
        (string certificate, string key) = TestCert.Ensure();
        return new ioxide.tls.TlsOptions { CertificatePath = certificate, KeyPath = key, Alpn = ["h2"] };
    }

    // ---- TcpConnectionDualPipe's writer, flushed from another thread while its connection is in transit ----------------

    private static void RegisterPipeWriter(Runner runner)
    {
        foreach (bool moves in new[] { true, false })
        {
            string where = moves ? "while its connection is between two reactors" : "control: without a move, its reactor held";
            runner.Test($"move pipe: a flush asked for from another thread, then cancelled, ends, and the cancel aborts the connection ({where})", () =>
                PipeWriterInTransit(moves, complete: false));
            runner.Test($"move pipe: a flush asked for from another thread, then the writer completed, is told the writer is complete once sent ({where})", () =>
                PipeWriterInTransit(moves, complete: true));
        }
    }

    private static void PipeWriterInTransit(bool moves, bool complete)
    {
        // One pipe per connection: Connect drops the clients the kernel gave B, and one of their handlers can run after A's.
        var pipes = new System.Collections.Concurrent.ConcurrentDictionary<TcpConnection, TcpConnectionDualPipe>();
        using var fleet = new MoveFleet(2, async conn =>
        {
            TcpConnectionDualPipe own = pipes[conn] = new TcpConnectionDualPipe(conn);
            while (!(await own.Input.ReadAsync()).IsCompleted)
            {
            }
        });
        (System.Net.Sockets.Socket client, TcpConnection conn) = fleet.Connect();
        Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");
        TcpConnectionDualPipe? pipe = pipes[conn];

        Task<FlushResult> first;
        using (Moves.Hold(fleet.B))
        {
            if (moves)
            {
                Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
            }
            else
            {
                Moves.On(fleet.A, () => { });
            }
            using Moves.Held? heldHome = moves ? null : Moves.Hold(fleet.A);   // without a move: its own reactor busy
            first = pipe!.Output.WriteAsync("push"u8.ToArray()).AsTask();   // from the test's thread, which is no reactor's
            Assert.True(SpinWait.SpinUntil(() => Moves.FlushOutstandingOf(conn), 5_000),
                $"the flush was never asked for: the write is {first.Status} {first.Exception?.GetBaseException()}; {Moves.Describe(conn)}");
            Thread.Sleep(20);
            Assert.True(!first.IsCompleted, "the flush completed while nobody could send it");
            if (complete)
            {
                pipe!.Output.Complete();
            }
            else
            {
                pipe!.Output.CancelPendingFlush();
            }
        }

        Assert.True(first.Wait(5_000), "the flush never completed");
        if (complete)
        {
            Assert.Equal("push", MoveFleet.Receive(client, 4));
            Assert.True(first.Result.IsCompleted, "a flush pending when the writer was completed reported it open");
            return;
        }

        // The cancel aborts the connection: the client reads what was flushed, then the FIN, and the connection is let go
        // once the client closes too. The abort finds the flush claimed, by the flush queue it drains first or by the
        // arrival that took it up in transit, so the client reads "push".
        string got = ReadToEnd(client);
        Assert.Equal("push", got);
        client.Shutdown(System.Net.Sockets.SocketShutdown.Both);

        // Its handler's read saw the end, and the connection was let go: the writer is past its life now.
        Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(fleet.A) + Moves.LiveOn(fleet.B) == 0, 5_000),
            $"the connection was never let go: {Moves.Describe(conn)}");
    }

    // Everything the client reads until the connection ends, which it must within 5 s.
    private static string ReadToEnd(System.Net.Sockets.Socket client)
    {
        client.ReceiveTimeout = 5_000;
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
        catch (System.Net.Sockets.SocketException e) when (e.SocketErrorCode == System.Net.Sockets.SocketError.ConnectionReset)
        {
            // ended by a reset
        }
        catch (System.Net.Sockets.SocketException e)
            when (e.SocketErrorCode is System.Net.Sockets.SocketError.TimedOut or System.Net.Sockets.SocketError.WouldBlock)
        {
            return Encoding.ASCII.GetString(got.ToArray()) + " (still open)";
        }
        return Encoding.ASCII.GetString(got.ToArray());
    }

    // ---- a raw h2c client, for frames HttpClient would batch ------------------------------------------------------------

    private static readonly byte[] Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray();

    private static byte[] Frame(byte type, byte flags, int stream, ReadOnlySpan<byte> payload)
    {
        var frame = new byte[9 + payload.Length];
        frame[0] = (byte)(payload.Length >> 16);
        frame[1] = (byte)(payload.Length >> 8);
        frame[2] = (byte)payload.Length;
        frame[3] = type;
        frame[4] = flags;
        System.Buffers.Binary.BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(5), stream);
        payload.CopyTo(frame.AsSpan(9));
        return frame;
    }

    private static byte[] Ping(long value)
    {
        Span<byte> payload = stackalloc byte[8];
        System.Buffers.Binary.BinaryPrimitives.WriteInt64BigEndian(payload, value);
        return Frame(6, 0, 0, payload);
    }

    // The next frame's type, flags and payload; null once the server has closed or reset the connection.
    private static (byte Type, byte Flags, byte[] Payload)? ReadFrame(System.Net.Sockets.Socket socket)
    {
        var header = new byte[9];
        if (!ReadExactly(socket, header))
        {
            return null;
        }
        int length = (header[0] << 16) | (header[1] << 8) | header[2];
        var payload = new byte[length];
        return ReadExactly(socket, payload) ? (header[3], header[4], payload) : null;
    }

    private static bool ReadExactly(System.Net.Sockets.Socket socket, byte[] into)
    {
        for (int got = 0; got < into.Length;)
        {
            int n;
            try
            {
                n = socket.Receive(into, got, into.Length - got, System.Net.Sockets.SocketFlags.None);
            }
            catch (System.Net.Sockets.SocketException)
            {
                return false;   // reset, or the receive timed out
            }
            if (n == 0)
            {
                return false;
            }
            got += n;
        }
        return true;
    }

    // PINGs written one at a time, a millisecond apart, so each is a delivery of its own, while the stack's reactor is busy.
    private static void PingsWhileStackBusy(bool follows, bool pinned)
    {
        const int pings = 300;   // more than the queue's 128 deliveries even if the kernel merges two writes in three
        Reactor? beganOn = null;
        bool overflowed = false;
        MoveFleet fleet = follows
            ? new MoveFleet(2, async conn =>
            {
                try
                {
                    beganOn = Reactor.Current;
                    await ServeLength(new TcpConnectionDualPipe(conn));
                }
                finally
                {
                    overflowed |= conn.RecvOverflowed;
                }
            })
            : ForeignFleet(2, pipe => ServeLength(pipe), (conn, reactor) =>
            {
                beganOn = reactor;
                conn.Pinned = pinned;
            }, ending: conn => overflowed |= conn.RecvOverflowed);
        using (fleet)
        {
            using System.Net.Sockets.Socket client = Moves.Connect(fleet.Port, receiveTimeoutMs: 10_000);
            client.Send([.. Preface, .. Frame(4, 0, 0, [])]);
            for (bool settings = false; !settings;)
            {
                var frame = ReadFrame(client);
                Assert.True(frame is not null, "the server closed before its SETTINGS");
                settings = frame!.Value.Type == 4 && (frame.Value.Flags & 1) == 0;
            }
            client.Send(Frame(4, 1, 0, []));   // SETTINGS ACK

            TcpConnection conn = fleet.TakeAccepted();
            Reactor home = beganOn!;
            Reactor other = fleet.Reactors.Single(r => r != home);
            Reactor busy = home;
            if (follows)
            {
                Moves.To(conn, other);   // the stack follows it
                busy = other;
            }
            else if (!pinned)
            {
                Moves.To(conn, other);   // the stack stays on home
            }

            using (Moves.Hold(busy))
            {
                for (int i = 0; i < pings; i++)
                {
                    client.Send(Ping(i));
                    Thread.Sleep(1);
                }
                AwaitPausedUnlessHeld(conn, busy);
            }

            var answered = new HashSet<long>();
            while (answered.Count < pings)
            {
                var frame = ReadFrame(client);
                if (frame is null)
                {
                    break;
                }
                if (frame.Value.Type == 6 && (frame.Value.Flags & 1) != 0)
                {
                    answered.Add(System.Buffers.Binary.BinaryPrimitives.ReadInt64BigEndian(frame.Value.Payload));
                }
            }
            overflowed |= conn.RecvOverflowed;
            Console.WriteLine($"   {answered.Count} of {pings} PINGs answered; the connection is on reactor {conn.Reactor.ShardIndex}, the stack's busy one is {busy.ShardIndex}; recv queue overflowed: {overflowed}");
            Assert.True(answered.Count == pings, $"{pings - answered.Count} of {pings} PINGs went unanswered; the connection's recv queue overflowed: {overflowed}");
        }
    }

    // A connection whose reactor isn't the busy one receives until RecvQueuePauseAt deliveries are queued, and then pauses its
    // recv; on the busy one nothing is received.
    private static void AwaitPausedUnlessHeld(TcpConnection conn, Reactor busy)
    {
        if (!ReferenceEquals(conn.Reactor, busy))
        {
            Assert.True(SpinWait.SpinUntil(() => RecvPauseTests.Pause(conn) == RecvPauseTests.PauseDown, 10_000),
                $"the connection's recv never paused while the stack's reactor was busy: {RecvPauseTests.Queued(conn)} queued");
        }
    }

    private const int UploadsAtOnce = 6;
    private const int UploadLength = 400 * 1024;

    private static Task ServeLength(IDuplexPipe pipe)
        => new Http2Connection(pipe).RunAsync(request => Http2Response.Text($"{request.Body.Length}"));

    // The stack's reactor is busy (Moves.Hold) for half a second while a few uploads are sent, each answered with the length
    // that arrived. Over a pipe of another kind, unpinned, the connection is first moved off the reactor the stack began on,
    // which is what Rebalance does to a connection of a busy reactor.
    private static void UploadsWhileStackBusy(bool foreign, bool pinned, int chunk = 8 * 1024)
    {
        Reactor? beganOn = null;
        bool overflowed = false;
        MoveFleet fleet = foreign
            ? ForeignFleet(2, pipe => ServeLength(pipe), (conn, reactor) =>
            {
                beganOn = reactor;
                conn.Pinned = pinned;
            }, ending: conn => overflowed |= conn.RecvOverflowed)
            : new MoveFleet(2, async conn =>
            {
                try
                {
                    beganOn = Reactor.Current;
                    await ServeLength(new TcpConnectionDualPipe(conn));
                }
                finally
                {
                    overflowed |= conn.RecvOverflowed;
                }
            });
        using (fleet)
        {
            using HttpClient client = H2Client(fleet.Port, tls: false);
            Assert.Equal("0", Get(client, "/"));
            TcpConnection conn = fleet.TakeAccepted();
            Reactor home = beganOn!;
            Reactor other = fleet.Reactors.Single(r => r != home);
            Reactor busy = home;
            if (!foreign)
            {
                Moves.To(conn, other);   // the stack follows it
                busy = other;
            }
            else if (!pinned)
            {
                Moves.To(conn, other);   // the stack stays on home
            }

            Task<string>[] uploads;
            using (Moves.Hold(busy))
            {
                uploads = Enumerable.Range(0, UploadsAtOnce).Select(i => Task.Run(async () =>
                {
                    using var content = new DuplexContent(Body($"/{i}", UploadLength), chunk);
                    using HttpResponseMessage response = await client.PostAsync($"/{i}", content);
                    return await response.Content.ReadAsStringAsync();
                })).ToArray();
                Thread.Sleep(500);
                AwaitPausedUnlessHeld(conn, busy);
            }

            bool finished = Task.WaitAll(uploads.Select(u => u.ContinueWith(_ => { })).ToArray(), 20_000);
            int answered = uploads.Count(u => u.IsCompletedSuccessfully && u.Result == $"{UploadLength}");
            string first = uploads.FirstOrDefault(u => u.IsFaulted)?.Exception?.GetBaseException().Message ?? "";
            overflowed |= conn.RecvOverflowed;
            Console.WriteLine($"   {answered} of {UploadsAtOnce} uploads answered whole; the connection is on reactor {conn.Reactor.ShardIndex}, "
                + $"the stack's busy one is {busy.ShardIndex}; recv queue overflowed: {overflowed}; first failure: {first}");
            Assert.True(finished && answered == UploadsAtOnce,
                $"{UploadsAtOnce - answered} of {UploadsAtOnce} uploads failed ({first}); the connection's recv queue overflowed: {overflowed}");
        }
    }
}
