using ioxide.http2;

namespace Ioxide.Tests;

/// <summary>
/// What a request may be made of, byte by byte: every value in each place that is checked, against the grammar written out
/// here a second time (RFC 9110 5.6.2 and 9.1, RFC 3986 3.1 and 3.2, RFC 9113 8.3.1). The cases of Http2FieldValidityTests
/// name one byte or two of each table.
/// </summary>
internal static class Http2FieldBytesTests
{
    // :method GET, :scheme http and :path / from the static table.
    private static readonly byte[] Get = [0x82, 0x86, 0x84];

    public static void Register(Runner runner)
    {
        foreach ((string place, Func<byte, byte[]> request, Func<char, bool> taken) in new (string, Func<byte, byte[]>, Func<char, bool>)[]
        {
            ("a field name", b => [.. Get, .. Raw([(byte)'x', b, (byte)'a'], "1"u8)], c => IsToken(c) && !char.IsAsciiLetterUpper(c)),
            ("the start of a field name", b => [.. Get, .. Raw([b, (byte)'a'], "1"u8)], c => IsToken(c) && !char.IsAsciiLetterUpper(c)),
            ("a :method", b => [0x02, 3, (byte)'G', b, (byte)'T', 0x86, 0x84], IsToken),
            ("a :scheme", b => [0x82, 0x06, 3, (byte)'h', b, (byte)'t', 0x84], c => char.IsAsciiLetterOrDigit(c) || "+-.".Contains(c)),
            ("an :authority", b => [.. Get, 0x01, 3, (byte)'a', b, (byte)'a'], IsAuthority),
            ("a host", b => [.. Get, .. Raw("host"u8, [(byte)'a', b, (byte)'a'])], IsAuthority),
            ("a :path", b => [0x82, 0x86, 0x04, 3, (byte)'/', b, (byte)'a'], c => c > ' ' && c is not ('#' or (char)0x7F)),   // bytes past ASCII too
        })
        {
            runner.Test($"h2 field bytes: of all 256 values, {place} takes those its grammar has and no other", () =>
            {
                List<int> wrong = [.. Enumerable.Range(0, 256).Where(b => IsServed(request((byte)b)) != taken((char)b))];
                Assert.True(wrong.Count == 0, $"taken though it may not be, or refused though it may: {string.Join(' ', wrong.Select(b => $"0x{b:x2}"))}");
            });
        }

        runner.Test("h2 field bytes: an OPTIONS takes a :path of * alone, or one from its slash", () =>
        {
            byte[] options = [0x02, 7, .. "OPTIONS"u8, 0x86];
            Assert.True(IsServed([.. options, 0x04, 1, (byte)'*']) && IsServed([.. options, 0x84]), "a good one was refused");
            Assert.True(!IsServed([.. options, 0x04, 2, .. "*a"u8]) && !IsServed([.. options, 0x04, 1, (byte)'a']) && !IsServed([.. options, 0x04, 0]), "a bad one was served");
        });

        // The object a request is assembled in is pooled, what it has seen of the last one with it.
        runner.Test("h2 field bytes: a host in one request is not a second one in the next", () =>
        {
            byte[] block = [.. Get, .. Raw("host"u8, "a"u8), .. Http2TrailerTests.Field("x-b", "w", index: true)];
            Assert.Equal(3, Http2MalformedRequestTests.Serve(block, out _, withReader: false, last: block).Count);
        });

        foreach ((string where, byte[] request, byte[] trailers) in new (string, byte[], byte[])[]
        {
            ("one in the request and one in its trailers", [.. Get, .. Raw("host"u8, "a"u8)], Raw("host"u8, "a"u8)),
            ("both in the trailers", Get, [.. Raw("host"u8, "a"u8), .. Raw("host"u8, "a"u8)]),
        })
        {
            runner.Test($"h2 field bytes: two hosts, {where}, reset the stream before the handler runs", () =>
            {
                using var client = new StrictClient();
                int served = 0;
                Task run = client.Connection.RunAsync(_ => { served++; return Http2Response.Text("ok"); });
                client.SendRequests();
                client.Drain();
                client.Feed(Http2FlowControlTests.FrameBytes(0x1, 0x4, 1, request));
                client.Feed(Http2FlowControlTests.FrameBytes(0x1, 0x5, 1, trailers));
                Assert.Equal("RST_STREAM 1 0x1", Http2ControlFrameTests.Errors(client.Drain()));
                client.Close(run);
                Assert.Equal(0, served);
            });
        }

        // RFC 9110 4.2.1 and 4.2.2: a recipient rejects an http or https URI whose host is empty. curl -H 'Host;' sends one.
        runner.Test("h2 field bytes: an empty :authority resets the stream before the handler runs, as an empty host does", () =>
            Assert.True(!IsServed([.. Get, 0x01, 0]) && !IsServed([.. Get, 0x01, 0, .. Raw("host"u8, "a"u8)]), "the handler ran"));

        // RFC 3986 3.1: scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )
        runner.Test("h2 field bytes: a :scheme that starts with no letter resets the stream before the handler runs", () =>
        {
            List<char> served = [.. "0189+-.".Where(c => IsServed([0x82, 0x06, 2, (byte)c, (byte)'a', 0x84]))];
            Assert.True(served.Count == 0, $"the handler ran for a :scheme that starts with {string.Join(' ', served)}");
        });
    }

    private static bool IsToken(char c) => char.IsAsciiLetterOrDigit(c) || "!#$%&'*+-.^_`|~".Contains(c);

    // unreserved, pct-encoded, sub-delims, a port's colon and an address's brackets; no "@", as 8.3.1 rules userinfo out.
    private static bool IsAuthority(char c) => char.IsAsciiLetterOrDigit(c) || "-._~%!$&'()*+,;=:[]".Contains(c);

    // Of two requests on the connection, the second always good, whether the first reached the handler too.
    private static bool IsServed(byte[] block)
        => Http2MalformedRequestTests.Serve([.. block, .. Http2TrailerTests.Field("x-b", "w", index: true)], out _, withReader: false).Count == 2;

    // A literal field without indexing, its name and value as raw bytes.
    private static byte[] Raw(ReadOnlySpan<byte> name, ReadOnlySpan<byte> value)
        => [0x00, (byte)name.Length, .. name, (byte)value.Length, .. value];
}
