using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using ioxide;
using ioxide.http2;

namespace Ioxide.Tests;

/// <summary>
/// The HTTP/2 stack while the reactor serving it and its connection is busy (held, Moves.Hold): what the client sends
/// meanwhile waits in the socket and comes in at once when the reactor is back, more than a recv buffer of it, so what the
/// stack answers to the later deliveries queues behind the flush of its answers to the first. PINGs sent one by one are
/// all answered, and uploads sent meanwhile all arrive whole, over ioxide's pipe and over a pipe of another kind around
/// it, which the stack, begun on the connection's reactor, is served on too.
/// </summary>
internal static class Http2BusyReactorTests
{
    private const byte SettingsType = 0x4, PingType = 0x6;
    private const byte Ack = 0x1;

    // More PINGs, 17 bytes each, than one 4 KiB recv buffer holds.
    private const int Pings = 300;

    private const int Uploads = 6;
    private const int UploadLength = 400 * 1024;

    private static readonly byte[] Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray();

    /// <summary>A pipe of another kind than ioxide's two, the application's own around ours: it says no host.</summary>
    private sealed class Around(IDuplexPipe inner) : IDuplexPipe
    {
        public PipeReader Input => inner.Input;
        public PipeWriter Output => inner.Output;
    }

    public static void Register(Runner runner)
    {
        foreach (bool around in new[] { false, true })
        {
            string over = around ? "over a pipe around ours" : "over ours";
            runner.Test($"h2 (http2, {over}): PINGs sent one by one while its reactor is busy are all answered", () =>
                PingsWhileBusy(around));
            runner.Test($"h2 (http2, {over}): uploads sent while its reactor is busy all arrive", () =>
                UploadsWhileBusy(around));
        }
    }

    // Each request is answered with the length of the body that arrived, and a hash of it.
    private static async Task Serve(TcpConnection conn, bool around)
    {
        var ours = new TcpConnectionDualPipe(conn);
        await new Http2Connection(around ? new Around(ours) : ours)
            .RunAsync(request => Http2Response.Text(Describe(request.Body.Span)));
    }

    // PINGs written a millisecond apart, each a write of its own, while the reactor is held.
    private static void PingsWhileBusy(bool around)
    {
        bool overflowed = false;
        using var fleet = new MoveFleet(1, async conn =>
        {
            try
            {
                await Serve(conn, around);
            }
            finally
            {
                overflowed |= conn.RecvOverflowed;   // before the connection is recycled, which clears it
            }
        });
        using Socket client = Moves.Connect(fleet.Port, receiveTimeoutMs: 10_000);
        client.Send([.. Preface, .. Frame(SettingsType, 0, [])]);
        for (bool settings = false; !settings;)
        {
            (byte Type, byte Flags, byte[] Payload)? frame = ReadFrame(client);
            Assert.True(frame is not null, "the server closed before its SETTINGS");
            settings = frame!.Value.Type == SettingsType && (frame.Value.Flags & Ack) == 0;
        }
        client.Send(Frame(SettingsType, Ack, []));
        TcpConnection conn = fleet.TakeAccepted();

        using (Moves.Hold(conn.Reactor))
        {
            for (int i = 0; i < Pings; i++)
            {
                client.Send(Ping(i));
                Thread.Sleep(1);
            }
        }

        var answered = new HashSet<long>();
        while (answered.Count < Pings && ReadFrame(client) is { } frame)
        {
            if (frame.Type == PingType && (frame.Flags & Ack) != 0)
            {
                answered.Add(BinaryPrimitives.ReadInt64BigEndian(frame.Payload));
            }
        }
        overflowed |= conn.RecvOverflowed;
        Assert.True(answered.Count == Pings,
            $"{Pings - answered.Count} of {Pings} PINGs went unanswered; the connection's recv queue overflowed: {overflowed}");
    }

    // The reactor is held for half a second while a few uploads are sent, each answered with what arrived.
    private static void UploadsWhileBusy(bool around)
    {
        bool overflowed = false;
        using var fleet = new MoveFleet(1, async conn =>
        {
            try
            {
                await Serve(conn, around);
            }
            finally
            {
                overflowed |= conn.RecvOverflowed;
            }
        });
        using HttpClient client = H2Client(fleet.Port);
        Task<string> first = client.GetStringAsync("/");
        Assert.True(first.Wait(20_000), "the first request was never answered");
        Assert.Equal(Describe([]), first.Result);
        TcpConnection conn = fleet.TakeAccepted();

        Task<string>[] uploads;
        using (Moves.Hold(conn.Reactor))
        {
            uploads = Enumerable.Range(0, Uploads).Select(i => Task.Run(async () =>
            {
                using var content = new ChunkedContent(Pattern(UploadLength, seed: i));
                using HttpResponseMessage response = await client.PostAsync($"/{i}", content);
                return await response.Content.ReadAsStringAsync();
            })).ToArray();
            Thread.Sleep(500);
        }

        Task.WaitAll(uploads.Select(u => u.ContinueWith(_ => { })).ToArray(), 20_000);
        int whole = Enumerable.Range(0, Uploads)
            .Count(i => uploads[i].IsCompletedSuccessfully && uploads[i].Result == Describe(Pattern(UploadLength, seed: i)));
        int waiting = uploads.Count(u => !u.IsCompleted);
        string failure = uploads.FirstOrDefault(u => u.IsFaulted)?.Exception?.GetBaseException().Message ?? "none";
        overflowed |= conn.RecvOverflowed;
        Assert.True(whole == Uploads,
            $"{Uploads - whole} of {Uploads} uploads did not arrive whole: {waiting} still waiting after 20 s, the first failure {failure}; "
            + $"the connection's recv queue overflowed: {overflowed}");
    }

    // Cleartext HTTP/2 with prior knowledge, as an h2c peer sends it.
    private static HttpClient H2Client(int port) => new(new SocketsHttpHandler())
    {
        BaseAddress = new Uri($"http://127.0.0.1:{port}"),
        DefaultRequestVersion = HttpVersion.Version20,
        DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        Timeout = TimeSpan.FromSeconds(20),
    };

    // The body in pieces, each flushed, as a client streams an upload.
    private sealed class ChunkedContent(byte[] bytes, int chunk = 8 * 1024) : HttpContent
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

    // Position-dependent, so a body reordered or cut shows.
    private static byte[] Pattern(int length, int seed)
    {
        var bytes = new byte[length];
        for (int i = 0; i < length; i++)
        {
            bytes[i] = (byte)((i * 31) + (i >> 9) + seed);
        }
        return bytes;
    }

    // Its length and FNV-1a hash.
    private static string Describe(ReadOnlySpan<byte> body)
    {
        uint hash = 2166136261;
        foreach (byte b in body)
        {
            hash = (hash ^ b) * 16777619;
        }
        return $"{body.Length} {hash:x8}";
    }

    // ---- a raw h2c client, for frames HttpClient would batch ------------------------------------------------------------

    private static byte[] Frame(byte type, byte flags, ReadOnlySpan<byte> payload)
    {
        var frame = new byte[9 + payload.Length];
        frame[0] = (byte)(payload.Length >> 16);
        frame[1] = (byte)(payload.Length >> 8);
        frame[2] = (byte)payload.Length;
        frame[3] = type;
        frame[4] = flags;
        payload.CopyTo(frame.AsSpan(9));   // stream 0: the connection's
        return frame;
    }

    private static byte[] Ping(long value)
    {
        Span<byte> payload = stackalloc byte[8];
        BinaryPrimitives.WriteInt64BigEndian(payload, value);
        return Frame(PingType, 0, payload);
    }

    // The next frame's type, flags and payload; null once the server has closed or reset the connection, or gone quiet.
    private static (byte Type, byte Flags, byte[] Payload)? ReadFrame(Socket socket)
    {
        var header = new byte[9];
        if (!ReadExactly(socket, header))
        {
            return null;
        }
        var payload = new byte[(header[0] << 16) | (header[1] << 8) | header[2]];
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
}
