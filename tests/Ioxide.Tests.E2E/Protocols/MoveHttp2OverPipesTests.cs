using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using ioxide;
using ioxide.http2;
using ioxide.nghttp2;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// The HTTP/2 stacks over connections that move (TcpOptions.Rebalance), for what MoveHttp2Tests and
/// MoveWrappedHttp2Tests leave out: over a pipe of another kind than ioxide's (an SslStream's, the application's own around
/// ours) the stack stays on the reactor it began on, unless the managed one is given the connection's host, so flow
/// control (responses past the peer's windows, uploads whose credit goes back as the handler reads) crosses between that
/// reactor and the connection's on every frame; the SslStream handshake of Playground/Http2/SslStream, which pins nothing;
/// and what a stop of one reactor does to a stack whose connection has left it, or that left with its connection.
/// </summary>
internal static class MoveHttp2OverPipesTests
{
    /// <summary>A pipe of another kind than ioxide's two: the stack can't see the connection under it.</summary>
    private enum Foreign
    {
        Around,        // the application's own pipe around ours, as one that counts or logs would be
        Ssl,           // an SslStream over a TcpConnectionStream, the handshake pinned as MoveWrappedHttp2Tests pins it
        SslUnpinned,   // the same with the handshake not pinned, as Playground/Http2/SslStream has it
    }

    private enum Shape
    {
        Big,        // a whole response, larger than the peer's stream window: the rest waits for credit (ParkRest)
        Streamed,   // a response written through the writer in chunks, each flushed: the writer waits for credit
        Echo,       // the request body read through the body reader and written back as it comes
    }

    private sealed class Around(IDuplexPipe inner) : IDuplexPipe
    {
        public PipeReader Input => inner.Input;
        public PipeWriter Output => inner.Output;
    }

    private sealed class StreamDuplexPipe(Stream stream) : IDuplexPipe   // Playground/Http2/SslStream's
    {
        public PipeReader Input { get; } = PipeReader.Create(stream, new StreamPipeReaderOptions(leaveOpen: true));
        public PipeWriter Output { get; } = PipeWriter.Create(stream, new StreamPipeWriterOptions(leaveOpen: true));
    }

    public static void Register(Runner runner)
    {
        RegisterPipeWriter(runner);
        foreach (bool native in new[] { false, true })
        {
            string stack = native ? "nghttp2" : "http2";
            foreach (Foreign over in Enum.GetValues<Foreign>())
            {
                foreach (Shape shape in Enum.GetValues<Shape>())
                {
                    // A recv queue no peer can fill here (RecvQueueEntries 4096): what else crosses between the stack's reactor and
                    // the connection's. With the default 64, the managed stack's echo fails: see the reproduction below.
                    runner.Test($"move h2 ({stack}, {Describe(over)}): {Describe(shape)} while the connection is moved all the time (a deep recv queue)", () =>
                        FlowControlUnderShuffle(native, over, shape, moves: true, queue: 4096));
                }
                runner.Test($"move h2 ({stack}, {Describe(over)}): control: {Describe(Shape.Echo)} without Rebalance", () =>
                    FlowControlUnderShuffle(native, over, Shape.Echo, moves: false, queue: 64));
            }

            foreach (Foreign over in new[] { Foreign.Around, Foreign.Ssl })
            {
                runner.Test($"move h2 ({stack}, {Describe(over)}): requests are dispatched on the reactor the stack began on, wherever the connection is", () =>
                    StaysWhereItBegan(native, over));

                if (!native && over == Foreign.Around)
                {
                    runner.Test($"move h2 ({stack}, {Describe(over)}, given the connection's host): requests are dispatched on the reactor the connection is on, wherever it goes", () =>
                        FollowsGivenHost());
                }

                runner.Test($"move h2 ({stack}, {Describe(over)}): the reactor the stack began on stops while its connection is on another: what becomes of the next request", () =>
                    BeganOnStops(native, over));
            }

            foreach (Ours ours in Enum.GetValues<Ours>())
            {
                runner.Test($"move h2 ({stack}, {Describe(ours)}): the reactor it was accepted on stops once it has left: its requests are still answered, from where it is", () =>
                    AcceptedOnStops(native, ours));
                if (ours != Ours.Connection)
                {
                    foreach (Shape shape in new[] { Shape.Big, Shape.Streamed })
                    {
                        runner.Test($"move h2 ({stack}, {Describe(ours)}): {Describe(shape)} while the connection is moved all the time", () =>
                            OursUnderShuffle(native, ours, shape));
                    }
                }
            }

            // Frames that no window bounds, PINGs here, each its own delivery: the same with either stack.
            runner.Test($"move h2 ({stack}, over ours): control: PINGs sent one by one while the reactor the stack and its connection are on is busy are all answered", () =>
                PingsWhileStackBusy(native, follows: true, pinned: false));
            runner.Test($"move h2 ({stack}, over a pipe around ours, connection pinned): control: PINGs sent one by one while the reactor the stack is on is busy are all answered", () =>
                PingsWhileStackBusy(native, follows: false, pinned: true));
            runner.Pending($"move h2 ({stack}, over a pipe around ours): PINGs sent one by one while the reactor the stack began on is busy, its connection on another, are all answered", () =>
                PingsWhileStackBusy(native, follows: false, pinned: false),
                because: "an unpinned stack over a pipe of another kind: past 64 deliveries the connection's recv queue overflows while the stack's reactor is busy, whatever the protocol's windows; such a connection is pinned (TcpOptions.Rebalance)",
                failsWith: "the connection's recv queue overflowed: True");

            // While the reactor the stack runs on is busy, uploads go on arriving. The controls: the stack follows the connection
            // (ioxide's pipe), or the connection is pinned to the stack's reactor; either way the busy reactor's thread is the one
            // that would receive, so what the peer sends waits in the socket, under TCP's flow control.
            runner.Test($"move h2 ({stack}, over ours): control: uploads sent while the reactor the stack and its connection are on is busy all arrive", () =>
                UploadsWhileStackBusy(native, over: null, pinned: false));
            foreach (Foreign over in new[] { Foreign.Around, Foreign.Ssl })
            {
                runner.Test($"move h2 ({stack}, {Describe(over)}, connection pinned): control: uploads sent while the reactor the stack is on is busy all arrive", () =>
                    UploadsWhileStackBusy(native, over, pinned: true));
                if (native)
                {
                    // nghttp2 never opens the connection's window past 65,535, which it credits from the stack's reactor: the peer
                    // can't get 64 deliveries ahead with 4 KiB buffers, in 8 KiB writes.
                    runner.Test($"move h2 ({stack}, {Describe(over)}): uploads sent while the reactor the stack began on is busy, its connection on another, all arrive", () =>
                        UploadsWhileStackBusy(native, over, pinned: false));
                    // In writes of 256 bytes the same 64 KiB can be more deliveries than the queue holds, as the PINGs above are: it
                    // overflowed in one of two runs, so it is no test here.
                }
                else
                {
                    runner.Pending($"move h2 ({stack}, {Describe(over)}): uploads sent while the reactor the stack began on is busy, its connection on another, all arrive", () =>
                        UploadsWhileStackBusy(native, over, pinned: false),
                        because: "an unpinned stack over a pipe of another kind reads through a hop to its reactor; the connection's reactor goes on receiving into its 64-entry recv queue, which overflows and resets the connection; such a connection is pinned (TcpOptions.Rebalance)",
                        failsWith: "the connection's recv queue overflowed: True");
                }
            }
        }
    }

    /// <summary>
    /// What the pending ones show, found by chance rather than by construction, so not in the suite: the echo under Moves.Shuffle
    /// with the default recv queue (64), and nghttp2 uploads in 256-byte writes while the stack's reactor is busy. The
    /// a runner of one's own registers these to look at it.
    /// </summary>
    public static void RegisterDiagnostics(Runner runner)
    {
        foreach (bool native in new[] { false, true })
        {
            string stack = native ? "nghttp2" : "http2";
            foreach (Foreign over in Enum.GetValues<Foreign>())
            {
                runner.Test($"move h2 diagnostic ({stack}, {Describe(over)}): {Describe(Shape.Echo)} while the connection is moved all the time (the default recv queue)", () =>
                    FlowControlUnderShuffle(native, over, Shape.Echo, moves: true, queue: 64));
            }
        }
        foreach (Foreign over in new[] { Foreign.Around, Foreign.Ssl })
        {
            runner.Test($"move h2 diagnostic (nghttp2, {Describe(over)}): uploads sent in 256-byte writes while the reactor the stack began on is busy, its connection on another, all arrive", () =>
                UploadsWhileStackBusy(native: true, over, pinned: false, chunk: 256));
        }
    }

    /// <summary>What a stack that follows its connection is given.</summary>
    private enum Ours { Connection, Pipe, Tls }

    private static string Describe(Ours ours) => ours switch
    {
        Ours.Connection => "given the connection",
        Ours.Pipe => "over ours",
        _ => "over our TLS pipe",
    };

    private static string Describe(Foreign over) => over switch
    {
        Foreign.Around => "over a pipe around ours",
        Foreign.Ssl => "over an SslStream, handshake pinned",
        _ => "over an SslStream, handshake not pinned, as Playground/Http2/SslStream",
    };

    private static string Describe(Shape shape) => shape switch
    {
        Shape.Big => "whole responses past the stream window come back whole",
        Shape.Streamed => "streamed responses past the stream window come back whole",
        _ => "uploads echoed from the thread pool come back whole",
    };

    // ---- the fleets ----------------------------------------------------------------------------------------------------

    private static X509Certificate2 Certificate()
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var certificate = X509Certificate2.CreateFromPemFile(certPath, keyPath);
        return X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pfx), null);
    }

    /// <summary>A fleet whose connections each carry an HTTP/2 stack over a pipe of another kind.</summary>
    private static MoveFleet ForeignFleet(int reactors, Foreign over, Func<IDuplexPipe, Task> serve, Action<TcpConnection, Reactor?>? began = null,
        bool moves = true, ServerConfig? config = null, Action<TcpConnection>? ending = null)
    {
        X509Certificate2? certificate = over == Foreign.Around ? null : Certificate();
        return new MoveFleet(reactors, async conn =>
        {
            SslStream? ssl = null;
            try
            {
                IDuplexPipe pipe;
                if (over == Foreign.Around)
                {
                    pipe = new Around(new TcpConnectionDualPipe(conn));
                }
                else
                {
                    if (over == Foreign.Ssl)
                    {
                        conn.Pinned = true;
                    }
                    ssl = new SslStream(new TcpConnectionStream(conn), leaveInnerStreamOpen: false);
                    await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                    {
                        ServerCertificate = certificate,
                        ApplicationProtocols = [SslApplicationProtocol.Http2],
                    });
                    conn.Pinned = false;
                    pipe = new StreamDuplexPipe(ssl);
                }
                began?.Invoke(conn, Reactor.Current);   // where RunAsync begins, and with it the stack
                await serve(pipe);
            }
            finally
            {
                ending?.Invoke(conn);   // before the connection can be recycled, which clears what it knew
                ssl?.Dispose();
                conn.DecRef();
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

    private static Task Serve(bool native, IDuplexPipe pipe, Shape shape)
    {
        if (!native)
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

        var ng = new Nghttp2Connection(pipe);
        return shape switch
        {
            Shape.Big => ng.RunAsync(async request =>
            {
                string path = PathOf(request.Path);
                await Wait(path);
                return new Nghttp2Response { Body = Body(path, LengthOf(path)) };
            }),
            Shape.Streamed => ng.RunAsync(async (request, writer) =>
            {
                string path = PathOf(request.Path);
                writer.WriteHeaders(new Nghttp2Response { Status = 200 });
                await StreamOut(path, writer, writer.FlushAsync);
            }),
            _ => ng.RunAsync((_, body, writer) => Echo(body.ReadAsync, () => writer.WriteHeaders(new Nghttp2Response { Status = 200 }), writer, writer.FlushAsync)),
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

    private static void FlowControlUnderShuffle(bool native, Foreign over, Shape shape, bool moves, int queue)
    {
        ServerConfig config = MoveFleet.Shared(new TcpOptions { WriteSlabSize = 4096, PoolMax = 64, RecvQueueEntries = queue });
        using var fleet = ForeignFleet(3, over, pipe => Serve(native, pipe, shape), moves: moves, config: config);
        RequestsUnderShuffle(fleet, shape, moves, tls: over != Foreign.Around);
    }

    // A stack that follows its connection, with the default recv queue: whole responses past the window go out through
    // ParkRest and CompleteParkedAsync, whose tail touches the connection's tables after an await.
    private static void OursUnderShuffle(bool native, Ours ours, Shape shape)
    {
        var services = new ioxide.tls.TlsService[3];
        using var fleet = new MoveFleet(3, async conn =>
        {
            try
            {
                switch (ours)
                {
                    case Ours.Connection:
                        await Serve(native, new TcpConnectionDualPipe(conn), shape);   // as new Http2Connection(conn) does
                        break;
                    case Ours.Pipe:
                        await Serve(native, new TcpConnectionDualPipe(conn), shape);
                        break;
                    default:
                        await using (var tls = new ioxide.tls.TlsConnectionDualPipe(conn, await services[Reactor.Current!.ShardIndex].AcceptAsync(conn)))
                        {
                            await Serve(native, tls, shape);
                        }
                        break;
                }
            }
            finally
            {
                conn.DecRef();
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
    private static void StaysWhereItBegan(bool native, Foreign over)
    {
        Reactor? beganOn = null;
        using var fleet = ForeignFleet(2, over, pipe => native
                ? new Nghttp2Connection(pipe).RunAsync(_ => Nghttp2Response.Text($"{Reactor.Current?.ShardIndex}"))
                : new Http2Connection(pipe).RunAsync(_ => Http2Response.Text($"{Reactor.Current?.ShardIndex}")),
            (_, reactor) => beganOn = reactor);
        using HttpClient client = H2Client(fleet.Port, over != Foreign.Around);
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

    // Given the connection's RingHost, the managed stack over a pipe of another kind is served where the connection is, as over
    // ours (#685): begun on one reactor, it answers from the other once the connection has moved there.
    private static void FollowsGivenHost()
    {
        using var fleet = new MoveFleet(2, async conn =>
        {
            try
            {
                await new Http2Connection(new Around(new TcpConnectionDualPipe(conn)), conn.RingHost)
                    .RunAsync(_ => Http2Response.Text($"{Reactor.Current?.ShardIndex}"));
            }
            finally
            {
                conn.DecRef();
            }
        });
        using HttpClient client = H2Client(fleet.Port, tls: false);
        string first = Get(client, "/");
        TcpConnection conn = fleet.TakeAccepted();
        Assert.Equal($"{conn.Reactor.ShardIndex}", first);
        for (int i = 0; i < 6; i++)
        {
            Reactor to = fleet.Reactors[(conn.Reactor.ShardIndex + 1) % 2];
            Moves.To(conn, to);
            Assert.Equal($"{to.ShardIndex}", Get(client, "/"));
        }
    }

    // Over a pipe of another kind the stack is the reactor's it began on, wherever its connection is: once that reactor has
    // stopped, what does the connection, alive on another, do with the next request?
    private static void BeganOnStops(bool native, Foreign over)
    {
        Reactor? beganOn = null;
        using var fleet = ForeignFleet(2, over, pipe => native
                ? new Nghttp2Connection(pipe).RunAsync(_ => Nghttp2Response.Text($"{Reactor.Current?.ShardIndex}"))
                : new Http2Connection(pipe).RunAsync(_ => Http2Response.Text($"{Reactor.Current?.ShardIndex}")),
            (_, reactor) => beganOn = reactor);
        using HttpClient client = H2Client(fleet.Port, over != Foreign.Around);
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
    private static void AcceptedOnStops(bool native, Ours ours)
    {
        var services = new ioxide.tls.TlsService[2];
        using var fleet = new MoveFleet(2, async conn =>
        {
            try
            {
                switch (ours)
                {
                    case Ours.Connection:
                        await ServeShard(native, null, conn);
                        break;
                    case Ours.Pipe:
                        await ServeShard(native, new TcpConnectionDualPipe(conn), conn);
                        break;
                    default:
                        await using (var tls = new ioxide.tls.TlsConnectionDualPipe(conn, await services[Reactor.Current!.ShardIndex].AcceptAsync(conn)))
                        {
                            await ServeShard(native, tls, conn);
                        }
                        break;
                }
            }
            finally
            {
                conn.DecRef();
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

    private static Task ServeShard(bool native, IDuplexPipe? pipe, TcpConnection conn)
    {
        if (native)
        {
            return (pipe is null ? new Nghttp2Connection(conn) : new Nghttp2Connection(pipe)).RunAsync(async r =>
            {
                await Wait(PathOf(r.Path));
                return Nghttp2Response.Text($"{Reactor.Current?.ShardIndex}");
            });
        }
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
            runner.Test($"move pipe: a flush asked for from another thread, then cancelled, is told so once sent, and the next is not ({where})", () =>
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
            try
            {
                while (!(await own.Input.ReadAsync()).IsCompleted)
                {
                }
            }
            finally
            {
                conn.DecRef();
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
        Assert.Equal("push", MoveFleet.Receive(client, 4));
        if (complete)
        {
            Assert.True(first.Result.IsCompleted, "a flush pending when the writer was completed reported it open");
            return;
        }
        Assert.True(first.Result.IsCanceled, "the cancelled flush was not reported cancelled");
        Task<FlushResult> second = pipe!.Output.WriteAsync("more"u8.ToArray()).AsTask();
        Assert.True(second.Wait(5_000), "the flush after the cancelled one never completed");
        Assert.True(!second.Result.IsCanceled, "the flush after the cancelled one was cancelled too");
        Assert.Equal("more", MoveFleet.Receive(client, 4));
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
    private static void PingsWhileStackBusy(bool native, bool follows, bool pinned)
    {
        const int pings = 300;   // three times the queue's 64 deliveries even if the kernel merges two writes in three
        Reactor? beganOn = null;
        bool overflowed = false;
        MoveFleet fleet = follows
            ? new MoveFleet(2, async conn =>
            {
                try
                {
                    beganOn = Reactor.Current;
                    await ServeLength(native, new TcpConnectionDualPipe(conn));
                }
                finally
                {
                    overflowed |= conn.RecvOverflowed;
                    conn.DecRef();
                }
            })
            : ForeignFleet(2, Foreign.Around, pipe => ServeLength(native, pipe), (conn, reactor) =>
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

    private const int UploadsAtOnce = 6;
    private const int UploadLength = 400 * 1024;

    private static Task ServeLength(bool native, IDuplexPipe pipe) => native
        ? new Nghttp2Connection(pipe).RunAsync(request => Nghttp2Response.Text($"{request.Body.Length}"))
        : new Http2Connection(pipe).RunAsync(request => Http2Response.Text($"{request.Body.Length}"));

    // The stack's reactor is busy (Moves.Hold) for half a second while a few uploads are sent, each answered with the length
    // that arrived. Over a pipe of another kind, unpinned, the connection is first moved off the reactor the stack began on,
    // which is what Rebalance does to a connection of a busy reactor.
    private static void UploadsWhileStackBusy(bool native, Foreign? over, bool pinned, int chunk = 8 * 1024)
    {
        Reactor? beganOn = null;
        bool overflowed = false;
        MoveFleet fleet = over is { } foreign
            ? ForeignFleet(2, foreign, pipe => ServeLength(native, pipe), (conn, reactor) =>
            {
                beganOn = reactor;
                conn.Pinned = pinned;
            }, ending: conn => overflowed |= conn.RecvOverflowed)
            : new MoveFleet(2, async conn =>
            {
                try
                {
                    beganOn = Reactor.Current;
                    await ServeLength(native, new TcpConnectionDualPipe(conn));
                }
                finally
                {
                    overflowed |= conn.RecvOverflowed;
                    conn.DecRef();
                }
            });
        using (fleet)
        {
            using HttpClient client = H2Client(fleet.Port, over is Foreign.Ssl or Foreign.SslUnpinned);
            Assert.Equal("0", Get(client, "/"));
            TcpConnection conn = fleet.TakeAccepted();
            Reactor home = beganOn!;
            Reactor other = fleet.Reactors.Single(r => r != home);
            Reactor busy = home;
            if (over is null)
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
