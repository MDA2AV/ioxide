using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using ioxide;
using ioxide.http2;

namespace Ioxide.Tests;

/// <summary>
/// The managed stack over a pipe of another kind than ioxide's, given the connection's host (#685), on connections that
/// move (TcpOptions.Rebalance). Given <c>conn.RingHost</c>, it follows its connection as over ioxide's pipes, so the
/// connection needs no pinning: each read is completed, and goes on, on the reactor the connection is on. These are
/// MoveHttp2OverPipesTests' cases that fail for a stack that stays on the reactor it began on, as one given no host does
/// (Pending there): uploads echoed under Moves.Shuffle with the default recv queue, and PINGs and uploads sent while a
/// reactor is busy. Each overflowed the connection's recv queue with the host ignored.
/// </summary>
internal static class MoveHttp2GivenHostTests
{
    private enum Foreign
    {
        Around,        // the application's own pipe around ours, as one that counts or logs would be
        SslUnpinned,   // an SslStream over a TcpConnectionStream, nothing pinned, as Playground/Http2/SslStream has it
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
        runner.Test("move h2 (http2, over a pipe around ours, given the connection's host): requests are dispatched on the reactor the connection is on, wherever it goes",
            FollowsGivenHost);

        runner.Test("move h2 (http2, over a pipe around ours, given the connection's host): uploads echoed from the thread pool come back whole while the connection is moved all the time (the default recv queue)",
            () => EchoUnderShuffle(Foreign.Around, fromPool: false));
        runner.Test("move h2 (http2, over a pipe around ours, given the connection's host, begun on the thread pool): uploads echoed from the thread pool come back whole while the connection is moved all the time (the default recv queue)",
            () => EchoUnderShuffle(Foreign.Around, fromPool: true));
        runner.Test("move h2 (http2, over an SslStream, handshake not pinned, as Playground/Http2/SslStream, given the connection's host): uploads echoed from the thread pool come back whole while the connection is moved all the time (the default recv queue)",
            () => EchoUnderShuffle(Foreign.SslUnpinned, fromPool: false));

        runner.Test("move h2 (http2, over a pipe around ours, given the connection's host): PINGs sent one by one while the reactor the stack began on is busy, its connection on another, are all answered",
            PingsWhileBeganOnBusy);
        runner.Test("move h2 (http2, over a pipe around ours, given the connection's host): uploads sent while the reactor the stack began on is busy, its connection on another, all arrive",
            () => UploadsWhileBusy(busyIsBeganOn: true));
        runner.Test("move h2 (http2, over a pipe around ours, given the connection's host): uploads sent while the reactor its connection moved to is busy all arrive",
            () => UploadsWhileBusy(busyIsBeganOn: false));
    }

    // Begun on one reactor, the stack answers from the other once the connection has moved there.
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

    // ---- the fleet ------------------------------------------------------------------------------------------------------

    private static X509Certificate2 Certificate()
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var certificate = X509Certificate2.CreateFromPemFile(certPath, keyPath);
        return X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pfx), null);
    }

    /// <summary>A fleet whose connections each carry the managed stack over a pipe of another kind, given the connection's host.</summary>
    private static MoveFleet HostFleet(int reactors, Foreign over, Func<IDuplexPipe, IRingHost, Task> serve, bool fromPool = false,
        ServerConfig? config = null, Action<TcpConnection, Reactor?>? began = null, Action<TcpConnection>? ending = null)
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
                    ssl = new SslStream(new TcpConnectionStream(conn), leaveInnerStreamOpen: false);
                    await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                    {
                        ServerCertificate = certificate,
                        ApplicationProtocols = [SslApplicationProtocol.Http2],
                    });
                    pipe = new StreamDuplexPipe(ssl);
                }
                if (fromPool)
                {
                    await Task.Delay(1).ConfigureAwait(false);   // RunAsync from the thread pool
                }
                began?.Invoke(conn, Reactor.Current);   // where RunAsync begins
                await serve(pipe, conn.RingHost);
            }
            finally
            {
                ending?.Invoke(conn);   // before the connection can be recycled, which clears what it knew
                ssl?.Dispose();
                conn.DecRef();
            }
        }, config);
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

    private static string Get(HttpClient client, string path)
    {
        Task<string> answer = client.GetStringAsync(path);
        Assert.True(answer.Wait(20_000), $"{path} was never answered");
        return answer.Result;
    }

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

    // ---- uploads echoed under Shuffle -----------------------------------------------------------------------------------

    private static Task ServeEcho(IDuplexPipe pipe, IRingHost host)
        => new Http2Connection(pipe, host).RunAsync((_, body, writer) =>
            Echo(body.ReadAsync, () => writer.WriteHeaders(new Http2Response { Status = 200 }), writer, writer.FlushAsync));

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

    // Uploads echoed back from the thread pool while Moves.Shuffle moves the connection every millisecond, with the
    // default recv queue of 64: a stack on a reactor other than its connection's overflows it.
    private static void EchoUnderShuffle(Foreign over, bool fromPool)
    {
        ServerConfig config = MoveFleet.Shared(new TcpOptions { WriteSlabSize = 4096, PoolMax = 64, RecvQueueEntries = 64 });
        bool overflowed = false;
        using var fleet = HostFleet(3, over, ServeEcho, fromPool, config, ending: conn => overflowed |= conn.RecvOverflowed);
        using HttpClient client = H2Client(fleet.Port, over != Foreign.Around);
        using var shuffle = new Moves.Shuffle(fleet.Reactors);

        const int callers = 4, each = 6;
        int done = 0, failed = 0;
        string first = "";
        Task[] running = Enumerable.Range(0, callers).Select(i => Task.Run(async () =>
        {
            for (int n = 0; n < each; n++)
            {
                string path = $"/{i}/{n}/{new string('x', n % 3)}";
                try
                {
                    byte[] upload = Body(path, 200_000 + n * 50_000);
                    using var content = new DuplexContent(upload);
                    using HttpResponseMessage response = await client.PostAsync(path, content);
                    byte[] back = await response.Content.ReadAsByteArrayAsync();
                    Assert.True(back.AsSpan().SequenceEqual(upload), $"{path}: {back.Length} of {upload.Length} bytes came back, the same up to {upload.AsSpan().CommonPrefixLength(back)}");
                    Interlocked.Increment(ref done);
                }
                catch (Exception e)
                {
                    if (Interlocked.Increment(ref failed) == 1)
                    {
                        first = $"{path}: {e.GetType().Name}: {e.Message}";
                    }
                    return;
                }
            }
        })).ToArray();
        bool finished = Task.WaitAll(running, 90_000);
        Console.WriteLine($"   {done} answered, {failed} of {callers} callers gave up ({first}), {shuffle.Made} moves, recv queue overflowed: {overflowed}");
        Assert.True(finished, $"a caller never finished: {done} answered, {shuffle.Made} moves");
        Assert.True(failed == 0, $"{failed} callers gave up, the first with {first}; the connection's recv queue overflowed: {overflowed}");
        Assert.True(shuffle.Made > 5, $"only {shuffle.Made} moves");
    }

    // ---- a reactor kept busy (Moves.Hold) --------------------------------------------------------------------------------

    private static Task ServeLength(IDuplexPipe pipe, IRingHost host)
        => new Http2Connection(pipe, host).RunAsync(request => Http2Response.Text($"{request.Body.Length}"));

    private static readonly byte[] Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray();

    private static byte[] Frame(byte type, byte flags, int stream, ReadOnlySpan<byte> payload)
    {
        var frame = new byte[9 + payload.Length];
        frame[0] = (byte)(payload.Length >> 16);
        frame[1] = (byte)(payload.Length >> 8);
        frame[2] = (byte)payload.Length;
        frame[3] = type;
        frame[4] = flags;
        BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(5), stream);
        payload.CopyTo(frame.AsSpan(9));
        return frame;
    }

    private static byte[] Ping(long value)
    {
        Span<byte> payload = stackalloc byte[8];
        BinaryPrimitives.WriteInt64BigEndian(payload, value);
        return Frame(6, 0, 0, payload);
    }

    private static (byte Type, byte Flags, byte[] Payload)? ReadFrame(Socket socket)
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

    private static bool ReadExactly(Socket socket, byte[] into)
    {
        for (int got = 0; got < into.Length;)
        {
            int n;
            try
            {
                n = socket.Receive(into, got, into.Length - got, SocketFlags.None);
            }
            catch (SocketException)
            {
                return false;
            }
            if (n == 0)
            {
                return false;
            }
            got += n;
        }
        return true;
    }

    // PINGs written one at a time, a millisecond apart, so each is a delivery of its own, while the reactor the stack began
    // on is busy and its connection is on the other: three times the queue's 64 deliveries.
    private static void PingsWhileBeganOnBusy()
    {
        const int pings = 300;
        Reactor? beganOn = null;
        bool overflowed = false;
        using MoveFleet fleet = HostFleet(2, Foreign.Around, ServeLength, began: (_, reactor) => beganOn = reactor,
            ending: conn => overflowed |= conn.RecvOverflowed);
        using Socket client = Moves.Connect(fleet.Port, receiveTimeoutMs: 10_000);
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
        Moves.To(conn, other);

        using (Moves.Hold(home))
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
                answered.Add(BinaryPrimitives.ReadInt64BigEndian(frame.Value.Payload));
            }
        }
        overflowed |= conn.RecvOverflowed;
        Console.WriteLine($"   {answered.Count} of {pings} PINGs answered; the connection is on reactor {conn.Reactor.ShardIndex}, the busy one is {home.ShardIndex}; recv queue overflowed: {overflowed}");
        Assert.True(answered.Count == pings, $"{pings - answered.Count} of {pings} PINGs went unanswered; the connection's recv queue overflowed: {overflowed}");
    }

    private const int UploadsAtOnce = 6;
    private const int UploadLength = 400 * 1024;

    // A few uploads, each answered with the length that arrived, sent while one reactor is busy for half a second: the one the
    // stack began on, or the one its connection was moved to, which is what Rebalance does to a connection of a busy reactor.
    private static void UploadsWhileBusy(bool busyIsBeganOn)
    {
        Reactor? beganOn = null;
        bool overflowed = false;
        using MoveFleet fleet = HostFleet(2, Foreign.Around, ServeLength, began: (_, reactor) => beganOn = reactor,
            ending: conn => overflowed |= conn.RecvOverflowed);
        using HttpClient client = H2Client(fleet.Port, tls: false);
        Assert.Equal("0", Get(client, "/"));
        TcpConnection conn = fleet.TakeAccepted();
        Reactor home = beganOn!;
        Reactor other = fleet.Reactors.Single(r => r != home);
        Moves.To(conn, other);
        Reactor busy = busyIsBeganOn ? home : other;

        Task<string>[] uploads;
        using (Moves.Hold(busy))
        {
            uploads = Enumerable.Range(0, UploadsAtOnce).Select(i => Task.Run(async () =>
            {
                using var content = new DuplexContent(Body($"/{i}", UploadLength));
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
            + $"the busy one is {busy.ShardIndex}; recv queue overflowed: {overflowed}; first failure: {first}");
        Assert.True(finished && answered == UploadsAtOnce,
            $"{UploadsAtOnce - answered} of {UploadsAtOnce} uploads failed ({first}); the connection's recv queue overflowed: {overflowed}");
    }
}
