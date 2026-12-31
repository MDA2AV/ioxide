using System.Text;
using ioxide;
using ioxide.http3;
using ioxide.nghttp3;
using static Ioxide.Tests.H3ErrorCodeTests;

namespace Ioxide.Tests;

/// <summary>
/// A request's field section on its way in: the QPACK integers it is made of, a HEADERS frame that arrives in pieces, and
/// what one may cost, on the wire and decoded. Framed by hand, as no client library sends any of these.
/// </summary>
internal static class H3FieldSectionTests
{
    private const ulong H3InternalError = 0x0102;
    private const ulong H3ExcessiveLoad = 0x0107;
    private const ulong QpackDecompressionFailed = 0x0200;

    // MaxHeaderListSize unless told otherwise, on both stacks.
    private const int DefaultLimit = 64 * 1024;

    // :method GET, :scheme https and :path / from the static table, and an :authority.
    internal static readonly byte[] Get = [0xD1, 0xD7, 0xC1, 0x50, 0x09, .. "localhost"u8];

    // The size of those four by RFC 9114 4.2.2: each name and value, and 32 bytes more.
    private const int GetSize = 7 + 3 + 7 + 5 + 5 + 1 + 10 + 9 + 4 * 32;

    public static void Register(Runner runner)
    {
        RegisterIntegers(runner);
        RegisterPieces(runner);
        RegisterSize(runner);

        runner.Test("http3/fields: what throws out of the run loop closes the connection with H3_INTERNAL_ERROR", () =>
        {
            var quic = new RecordingQuic { OnSend = static () => throw new InvalidOperationException("the send failed, for the test") };
            Task run = StartPure(quic, out _, closeTransport: false, (0, Headers(Get), true));

            Assert.True(run.IsFaulted, "control: nothing left the run loop, so this proves nothing");
            AssertClosedWith(quic, H3InternalError, "H3_INTERNAL_ERROR");
        });
    }

    // RFC 9204 4.1.1: up to 62 bits. Ten bytes can say 2^63 and more, which is no index and no length.
    private static void RegisterIntegers(Runner runner)
    {
        foreach ((string what, byte[] section) in new[]
        {
            ("a static index of 2^63 and more", (byte[])[0, 0, .. Get, .. Integer(0xC0, 6, (1UL << 63) + 62)]),
            ("a static index of 2^62", [0, 0, .. Get, .. Integer(0xC0, 6, 1UL << 62)]),
            ("a name's static index of 2^63 and more", [0, 0, .. Get, .. Integer(0x50, 4, (1UL << 63) + 14), 0x00]),
            ("a value's length of 2^63 and more, 126 in its low 32 bits, ahead of 126 bytes", [0, 0, .. Get, .. Integer(0x50, 4, 29), .. Integer(0x00, 7, (1UL << 63) + 126), .. Enumerable.Repeat((byte)'v', 126)]),
            ("a name's length of 2^63 and more, 6 in its low 32 bits, ahead of 6 bytes", [0, 0, .. Get, .. Integer(0x20, 3, (1UL << 63) + 6), .. "x-evil"u8, 0x01, (byte)'v']),
            ("a Delta Base of 2^62", [0, .. Integer(0x00, 7, 1UL << 62), .. Get]),
            ("a negative Base", [0, 0x80, .. Get]),
            ("an integer that runs on in zeros", [0, 0, .. Get, 0xFF, .. Enumerable.Repeat((byte)0x80, 40), 0x00]),
            ("an integer cut short", [0, 0, .. Get, 0xFF, 0xFF, 0xFF]),
            ("a value one byte short of its length", [0, 0, .. Get, .. Field("x-a", "vv")[..^1]]),
        })
        {
            byte[] frame = Headers(section, prefixed: true);
            runner.Test($"http3/fields: {what} closes with QPACK_DECOMPRESSION_FAILED, and no handler runs", () =>
            {
                var quic = new RecordingQuic();
                Task run = StartPure(quic, out Served served, closeTransport: false, (0, frame, true));

                Assert.True(run.IsCompletedSuccessfully, $"the run loop ended as {run.Status}: {run.Exception?.GetBaseException().Message}");
                Assert.Equal(0, served.Count);
                AssertClosedWith(quic, QpackDecompressionFailed, "QPACK_DECOMPRESSION_FAILED");
            });
        }

        runner.Test("http3/fields: control: a Delta Base of 2^62-1, which nothing refers to, is served", () =>
        {
            var quic = new RecordingQuic();
            StartPure(quic, out Served served, closeTransport: true, (0, Headers([0, .. Integer(0x00, 7, (1UL << 62) - 1), .. Get], prefixed: true), true));
            Assert.Equal(1, served.Count);
            Assert.True(quic.ClosedWith is null, $"the connection was closed with 0x{quic.ClosedWith:x}");
        });
    }

    private static void RegisterPieces(Runner runner)
    {
        foreach (int size in new[] { 1, 7, 100, 1200 })
        {
            int piece = size;
            runner.Test($"http3/fields: a HEADERS frame that arrives in pieces of {piece} is served whole, and so are the body and the request behind it", () =>
            {
                (string Name, string Value)[] fields = [.. Enumerable.Range(0, 60).Select(i => ($"x-{i}", new string((char)('a' + i % 26), i)))];
                byte[] request = [.. Headers([.. Get, .. fields.SelectMany(f => Field(f.Name, f.Value))]), 0x00, 0x05, .. "hello"u8];

                var quic = new RecordingQuic();
                var served = new List<string>();
                Task run = new Http3Connection(quic).RunAsync(r =>
                {
                    served.Add($"{Encoding.ASCII.GetString(r.Body.Span)} {string.Join(",", r.Headers.Select(h => $"{Ascii(h.Name)}={Ascii(h.Value)}"))}");
                    return Http3Response.Text("ok");
                });
                foreach (long stream in new[] { 0L, 4L })
                {
                    for (int at = 0; at < request.Length; at += piece)
                    {
                        Feed(quic, stream, request[at..Math.Min(at + piece, request.Length)], fin: at + piece >= request.Length);
                    }
                }
                quic.MarkClosed();

                string expected = $"hello {string.Join(",", fields.Select(f => $"{f.Name}={f.Value}"))}";
                Assert.True(run.IsCompletedSuccessfully, $"the run loop ended as {run.Status}");
                Assert.True(served.SequenceEqual([expected, expected]), $"the handler was handed: {string.Join(" / ", served)}");
            });
        }

        // As many streams as a client may have open, each with the first bytes of a frame that announces the most one may.
        runner.Test("http3/fields: a HEADERS frame holds memory for what has arrived of it, not for the length it announces", () =>
        {
            var quic = new RecordingQuic();
            Task run = new Http3Connection(quic).RunAsync(static _ => Http3Response.Text("ok"));
            byte[] start = [0x01, .. Varint(DefaultLimit), 0x00];
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 1024; i++)
            {
                Feed(quic, i * 4, start, fin: false);
            }
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            quic.MarkClosed();

            Assert.True(run.IsCompletedSuccessfully && quic.ClosedWith is null, "control: the connection did not take the frames");
            Assert.True(allocated < 4 * 1024 * 1024, $"1024 frames that announce 64 KiB and have one byte in took {allocated:N0} bytes");
        });
    }

    private static void RegisterSize(Runner runner)
    {
        foreach (string stack in new[] { "http3", "nghttp3" })
        {
            bool native = stack == "nghttp3";
            foreach (bool withReader in new[] { false, true })
            {
                bool reader = withReader;
                string form = $"{stack}/fields ({(reader ? "a body reader" : "the whole request")})";

                // content-security-policy, 76 bytes of name and value, for the two bytes of its index.
                runner.Test($"{form}: a field section that decodes to more than MaxHeaderListSize is reset with H3_EXCESSIVE_LOAD, whatever it takes on the wire, and the connection serves on", () =>
                {
                    byte[] section = [.. Get, .. Enumerable.Repeat(Integer(0xC0, 6, 85), 30_000).SelectMany(b => b)];
                    var quic = new RecordingQuic();
                    List<string> served = Serve(quic, reader, out Task run, native: native);

                    long before = GC.GetAllocatedBytesForCurrentThread();
                    Feed(quic, 0, Headers(section), fin: false);
                    long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
                    Feed(quic, 4, Headers(Get), fin: true);
                    quic.MarkClosed();

                    AssertOnlyReset(quic, run, stream: 0);
                    Assert.True(served.SequenceEqual(["4"]), $"the handler was handed streams {string.Join(", ", served)}");
                    Assert.True(allocated < 512 * 1024, $"a section of {section.Length:N0} bytes took {allocated:N0}");
                });

                runner.Test($"{form}: fields of MaxHeaderListSize as RFC 9114 4.2.2 measures them are served, and one byte more is refused", () =>
                {
                    foreach (int limit in new[] { 0, 1000, 200_000 })
                    {
                        int size = limit == 0 ? DefaultLimit : limit;
                        byte[] Section(int of)
                        {
                            int left = of - GetSize, lines = left / 60_000 + 1;   // nghttp3 takes no value past 64 KiB
                            return Headers([.. Get, .. Enumerable.Range(0, lines).SelectMany(i => Field("x-a", new string('v', left / lines + (i == 0 ? left % lines : 0) - 3 - 32)))]);
                        }
                        var quic = new RecordingQuic();
                        List<string> served = Serve(quic, reader, out Task run, native: native, limit: limit);
                        Feed(quic, 0, Section(size), fin: true);
                        Feed(quic, 4, Section(size), fin: true);   // in the first one's request, whose limit was used up
                        Feed(quic, 8, Section(size + 1), fin: true);
                        quic.MarkClosed();

                        Assert.True(served.SequenceEqual(["0", "4"]), $"at {size}, the handler was handed streams {string.Join(", ", served)}");
                        AssertOnlyReset(quic, run, stream: 8);
                    }
                });
            }
        }

        runner.Test("http3/fields: a HEADERS frame longer than MaxHeaderListSize has its stream reset with H3_EXCESSIVE_LOAD before it is in, and the connection serves on", () =>
        {
            foreach (int length in new[] { 1000, 1001 })
            {
                var quic = new RecordingQuic();
                List<string> served = Serve(quic, withReader: false, out Task run, limit: 1000);
                Feed(quic, 0, [0x01, .. Varint(length)], fin: false);
                Assert.True(quic.Resets.SequenceEqual(length > 1000 ? [(0L, H3ExcessiveLoad)] : []), $"a frame of {length}: resets {string.Join(", ", quic.Resets)}");
                Feed(quic, 0, new byte[length], fin: length > 1000);
                Feed(quic, 4, Headers(Get), fin: true);
                Assert.True(length > 1000 ? served.SequenceEqual(["4"]) && quic.ClosedWith is null : quic.ClosedWith == QpackDecompressionFailed,
                    $"a frame of {length}: the handler was handed streams {string.Join(", ", served)}, closed with 0x{quic.ClosedWith:x}");
                quic.MarkClosed();
                Assert.True(run.IsCompletedSuccessfully, $"the run loop ended as {run.Status}");
            }
        });

        foreach (string stack in new[] { "http3", "nghttp3" })
        {
            bool native = stack == "nghttp3";
            runner.Test($"{stack}/fields: trailers past MaxHeaderListSize have their stream reset under its handler, whose read fails, and the connection serves on", () =>
            {
                var quic = new RecordingQuic();
                var bodies = new List<string>();
                async ValueTask Drain(long stream, Func<ValueTask<ReadOnlyMemory<byte>>> read)
                {
                    try
                    {
                        while (!(await read()).IsEmpty)
                        {
                        }
                        bodies.Add($"{stream} whole");
                    }
                    catch (IOException)
                    {
                        bodies.Add($"{stream} failed");
                    }
                }
                Task run = native
                    ? new Nghttp3Connection(quic, new Nghttp3Options { MaxHeaderListSize = 1000 }).RunAsync(async (request, body) =>
                    {
                        await Drain(request.StreamId, body.ReadAsync);
                        return Nghttp3Response.Text("ok");
                    })
                    : new Http3Connection(quic, new Http3Options { MaxHeaderListSize = 1000 }).RunAsync(async (request, body) =>
                    {
                        await Drain(request.StreamId, body.ReadAsync);
                        return Http3Response.Text("ok");
                    });

                byte[] Upload(int trailers) => [.. Headers(Get), 0x00, 0x05, .. "hello"u8, .. Headers(Field("x-a", new string('v', trailers - 3 - 32)))];
                Feed(quic, 0, Upload(trailers: 1100), fin: true);
                foreach ((long stream, ulong code) in quic.Resets.ToArray())
                {
                    Assert.True(quic.EnqueueStreamEvent(stream, QuicStreamEvent.StopSending, code), "the recv ring rejected the item");   // as the engine does for a reset
                }
                Feed(quic, 4, Upload(trailers: 1000), fin: true);

                Assert.True(bodies.SequenceEqual(["0 failed", "4 whole"]), $"the bodies ended: {string.Join(", ", bodies)}");
                quic.MarkClosed();
                AssertOnlyReset(quic, run, stream: 0);
            });
        }

        runner.Test("http3/fields: a value of 300,000 bytes is served under a limit of 400,000", () =>
        {
            var quic = new RecordingQuic();
            List<string> served = Serve(quic, withReader: false, out Task run, r => $"{r.Headers[0].Value.Length}", limit: 400_000);
            Feed(quic, 0, Headers([.. Get, .. Field("x-a", new string('v', 300_000))]), fin: true);
            quic.MarkClosed();
            Assert.True(run.IsCompletedSuccessfully && served.SequenceEqual(["300000"]), $"the handler was handed: {string.Join(", ", served)}, closed with 0x{quic.ClosedWith:x}");
        });
    }

    private static void AssertOnlyReset(RecordingQuic quic, Task run, long stream)
    {
        Assert.True(run.IsCompletedSuccessfully && quic.ClosedWith is null, $"the connection ended: {run.Status}, 0x{quic.ClosedWith:x}");
        // Distinct, as nghttp3 gives up the two directions of a stream one by one, and each time both are reset.
        Assert.True(quic.Resets.Distinct().SequenceEqual([(stream, H3ExcessiveLoad)]), $"expected stream {stream} alone reset with H3_EXCESSIVE_LOAD, got [{string.Join(", ", quic.Resets)}]");
    }

    /// <summary>Serve over <paramref name="quic"/> and list the streams the handler was handed. A limit of 0 is the default.</summary>
    internal static List<string> Serve(RecordingQuic quic, bool withReader, out Task run, Func<Http3Request, string>? describe = null, bool native = false, int limit = 0)
    {
        var served = new List<string>();
        if (native)
        {
            ValueTask<Nghttp3Response> HandleNative(Nghttp3Request request)
            {
                served.Add($"{request.StreamId}");
                return new ValueTask<Nghttp3Response>(Nghttp3Response.Text("ok"));
            }
            var connection = new Nghttp3Connection(quic, limit == 0 ? null : new Nghttp3Options { MaxHeaderListSize = limit });
            run = withReader ? connection.RunAsync((request, _) => HandleNative(request)) : connection.RunAsync(HandleNative);
            return served;
        }

        ValueTask<Http3Response> Handle(Http3Request request)
        {
            served.Add(describe is null ? $"{request.StreamId}" : describe(request));
            return new ValueTask<Http3Response>(Http3Response.Text("ok"));
        }
        var managed = new Http3Connection(quic, limit == 0 ? null : new Http3Options { MaxHeaderListSize = limit });
        run = withReader ? managed.RunAsync((request, _) => Handle(request)) : managed.RunAsync(Handle);
        return served;
    }

    /// <summary>One read of its own, which the run loop serves before this returns.</summary>
    internal static void Feed(RecordingQuic quic, long stream, byte[] bytes, bool fin)
    {
        Assert.True(quic.EnqueueStreamData(stream, bytes, fin), "the recv ring rejected the item");
        quic.SignalDataArrived();
    }

    /// <summary>A HEADERS frame: Required Insert Count 0 and Base 0, unless the section has its own, then its lines.</summary>
    internal static byte[] Headers(byte[] section, bool prefixed = false)
        => prefixed ? [0x01, .. Varint(section.Length), .. section] : Headers([0x00, 0x00, .. section], prefixed: true);

    /// <summary>A literal field line with a literal name, neither Huffman coded.</summary>
    internal static byte[] Field(string name, string value)
        => [.. Integer(0x20, 3, (ulong)name.Length), .. Encoding.Latin1.GetBytes(name), .. Integer(0x00, 7, (ulong)value.Length), .. Encoding.Latin1.GetBytes(value)];

    /// <summary>A prefixed integer (RFC 7541 5.1) behind the bits of <paramref name="first"/>, of any size: the server's own encoder stops at what it needs.</summary>
    internal static byte[] Integer(int first, int prefixBits, ulong value)
    {
        ulong max = (1UL << prefixBits) - 1;
        if (value < max)
        {
            return [(byte)((uint)first | value)];
        }

        var bytes = new List<byte> { (byte)((uint)first | max) };
        for (value -= max; value >= 0x80; value >>= 7)
        {
            bytes.Add((byte)(0x80 | value));
        }
        bytes.Add((byte)value);
        return [.. bytes];
    }

    // RFC 9000 16, in four bytes.
    internal static byte[] Varint(int value) => [(byte)(0x80 | value >> 24), (byte)(value >> 16), (byte)(value >> 8), (byte)value];

    internal static string Ascii(ReadOnlyMemory<byte> bytes) => Encoding.Latin1.GetString(bytes.Span);
}
