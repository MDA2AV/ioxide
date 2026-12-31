using ioxide;
using ioxide.http3;
using static Ioxide.Tests.H3ErrorCodeTests;
using static Ioxide.Tests.H3FieldSectionTests;

namespace Ioxide.Tests;

/// <summary>
/// The fields a request may carry (RFC 9114 4.2, 10.3) and the pseudo-headers it has to (4.3.1). Any other request is
/// malformed: its stream is reset with H3_MESSAGE_ERROR ahead of its handler, and the connection serves on. An HTTP/1.1 hop
/// behind the handler would read what these carry as something else: another field, another request target, another length.
/// H3ErrorCodeTests has the pseudo-headers that are repeated, unknown or out of place.
/// </summary>
internal static class H3FieldValidityTests
{
    private const ulong H3MessageError = 0x010e;

    // From the static table: :method GET, :scheme https and :path /, and names a literal value follows.
    private const byte Method = 0xD1, Scheme = 0xD7, Path = 0xC1;
    private static readonly byte[] MethodName = [0x5F, 0x00], SchemeName = [0x5F, 0x07], PathName = [0x51], Authority = [0x50, 0x09, .. "localhost"u8];

    public static void Register(Runner runner)
    {
        foreach ((string what, byte[] section) in new[]
        {
            ("an uppercase letter in a field name", (byte[])[.. Get, .. Field("x-A", "1")]),
            ("a field with no name", [.. Get, .. Field("", "1")]),
            ("a space in a field name", [.. Get, .. Field("x a", "1")]),
            ("a colon in a field name", [.. Get, .. Field("transfer-encoding:chunked", "x")]),
            ("a byte past ASCII in a field name", [.. Get, .. Field("x\u00e9", "1")]),

            ("CR LF and another field in a value", [.. Get, .. Field("x-a", "b\r\ntransfer-encoding: chunked")]),
            ("a NUL in a value", [.. Get, .. Field("x-a", "b\0c")]),
            ("a control character in a value", [.. Get, .. Field("x-a", "b\u0001c")]),
            ("a DEL in a value", [.. Get, .. Field("x-a", "b\u007fc")]),

            ("a connection field", [.. Get, .. Field("connection", "close")]),
            ("a keep-alive field", [.. Get, .. Field("keep-alive", "timeout=5")]),
            ("a proxy-connection field", [.. Get, .. Field("proxy-connection", "keep-alive")]),
            ("a transfer-encoding field", [.. Get, .. Field("transfer-encoding", "chunked")]),
            ("an upgrade field", [.. Get, .. Field("upgrade", "websocket")]),
            ("a te field other than trailers", [.. Get, .. Field("te", "gzip")]),

            ("no :method", [Scheme, Path, .. Authority]),
            ("no :scheme", [Method, Path, .. Authority]),
            ("no :path", [Method, Scheme, .. Authority]),
            ("neither :authority nor host", [Method, Scheme, Path]),
            ("an empty :method", [.. MethodName, 0x00, Scheme, Path, .. Authority]),
            ("an empty :scheme", [Method, .. SchemeName, 0x00, Path, .. Authority]),
            ("an empty :path", [Method, Scheme, .. PathName, 0x00, .. Authority]),
            ("an empty :authority", [Method, Scheme, Path, 0xC0]),
            ("an empty :authority and a host", [Method, Scheme, Path, 0xC0, .. Field("host", "localhost")]),
            ("an empty host", [Method, Scheme, Path, .. Field("host", "")]),
            ("an empty host behind an :authority", [.. Get, .. Field("host", "")]),

            ("LF in :path", [Method, Scheme, .. PathName, 3, .. "/\na"u8, .. Authority]),
            ("a DEL in :path", [Method, Scheme, .. PathName, 3, .. "/\u007fa"u8, .. Authority]),
            ("a space in :path", [Method, Scheme, .. PathName, 10, .. "/ HTTP/1.1"u8, .. Authority]),
            ("a fragment in :path", [Method, Scheme, .. PathName, 4, .. "/a#b"u8, .. Authority]),
            ("a :path that starts with no slash", [Method, Scheme, .. PathName, 7, .. "@evil/a"u8, .. Authority]),
            ("a :path of * for a GET", [Method, Scheme, .. PathName, 1, (byte)'*', .. Authority]),
            ("a tab in :method", [.. MethodName, 5, .. "GET\t/"u8, Scheme, Path, .. Authority]),
            ("a :method that is no token", [.. MethodName, 4, .. "GET/"u8, Scheme, Path, .. Authority]),
            ("a :scheme with more behind it", [Method, .. SchemeName, 9, .. "https://a"u8, Path, .. Authority]),
            ("a slash in :authority", [Method, Scheme, Path, 0x50, 3, .. "a/b"u8]),
            ("a userinfo in :authority", [Method, Scheme, Path, 0x50, 3, .. "u@h"u8]),
            ("a space in host", [Method, Scheme, Path, .. Field("host", "a b")]),
            ("a repeated host", [.. Get, .. Field("host", "localhost"), .. Field("host", "localhost")]),
            ("a host that is not the :authority", [.. Get, .. Field("host", "evil")]),
            ("a host that is only the start of the :authority", [.. Get, .. Field("host", "local")]),

            ("a CONNECT with a :scheme", [.. Connect, Scheme, .. Authority]),
            ("a CONNECT with a :path", [.. Connect, Path, .. Authority]),
            ("a CONNECT without :authority", [.. Connect, .. Field("host", "localhost")]),
            ("a CONNECT with an empty :authority", [.. Connect, 0xC0]),
            ("a CONNECT with a host that is not its :authority", [.. Connect, .. Authority, .. Field("host", "evil")]),
            ("a :protocol, which nothing here takes", [.. Connect, Scheme, Path, .. Authority, .. Field(":protocol", "websocket")]),
        })
        {
            foreach (bool withReader in new[] { false, true })
            {
                bool reader = withReader;
                byte[] frame = Headers(section);
                runner.Test($"http3/validity ({(reader ? "a body reader" : "the whole request")}): {what} resets the stream with H3_MESSAGE_ERROR ahead of the handler, and the connection serves on", () =>
                {
                    var quic = new RecordingQuic();
                    List<string> served = Serve(quic, reader, out Task run, Describe);
                    Feed(quic, 0, frame, fin: true);
                    Feed(quic, 4, Headers(Get), fin: true);
                    quic.MarkClosed();

                    AssertRefused(quic, run);
                    Assert.True(served.SequenceEqual(["4 GET https / localhost"]), $"the handler was handed: {string.Join(" | ", served)}");
                });
            }
        }

        // nghttp3 itself takes these.
        foreach ((string what, byte[] section) in new[]
        {
            ("a fragment in :path", (byte[])[Method, Scheme, .. PathName, 4, .. "/a#b"u8, .. Authority]),
            ("a host that is not the :authority", [.. Get, .. Field("host", "evil")]),
            ("a CONNECT with a host that is not its :authority", [.. Connect, .. Authority, .. Field("host", "evil")]),
        })
        {
            foreach (bool withReader in new[] { false, true })
            {
                bool reader = withReader;
                runner.Test($"nghttp3/validity ({(reader ? "a body reader" : "the whole request")}): {what} resets the stream with H3_MESSAGE_ERROR ahead of the handler, and the connection serves on", () =>
                {
                    var quic = new RecordingQuic();
                    List<string> served = Serve(quic, reader, out Task run, native: true);
                    Feed(quic, 0, Headers(section), fin: true);
                    Assert.True(quic.EnqueueStreamEvent(0, QuicStreamEvent.Closed, H3MessageError), "the recv ring rejected the item");   // its request object serves stream 4
                    Feed(quic, 4, Headers([.. Get, .. Field("host", "localhost")]), fin: true);
                    Feed(quic, 8, Headers([Method, Scheme, Path, 0x50, 9, .. "[::1]:443"u8]), fin: true);   // the host before it is not its own
                    quic.MarkClosed();

                    AssertRefused(quic, run);
                    Assert.True(served.SequenceEqual(["4", "8"]), $"the handler was handed streams {string.Join(", ", served)}");
                });
            }
        }

        // One request object serves them all, one after the other.
        runner.Test("http3/validity: a request's host is not the next one's, which may have its own and has to have one", () =>
        {
            byte[] host = Field("host", "localhost");
            var quic = new RecordingQuic();
            List<string> served = Serve(quic, withReader: false, out Task run, Describe);
            Feed(quic, 4, Headers([.. Get, .. host]), fin: true);
            Feed(quic, 8, Headers([.. Get, .. host]), fin: true);
            Feed(quic, 0, Headers([Method, Scheme, Path]), fin: true);
            quic.MarkClosed();

            AssertRefused(quic, run);
            Assert.True(served.SequenceEqual(["4 GET https / localhost host=localhost", "8 GET https / localhost host=localhost"]), $"the handler was handed: {string.Join(" | ", served)}");
        });

        RegisterServed(runner);
        RegisterTrailers(runner);
    }

    private static byte[] Connect => [0xCF];

    private static void RegisterServed(Runner runner)
    {
        foreach ((string what, byte[] section, string expected) in new[]
        {
            ("te: TRAILERS", (byte[])[.. Get, .. Field("te", "TRAILERS")], "GET https / localhost te=TRAILERS"),
            ("a name of every punctuation mark it may have", [.. Get, .. Field("x-!#$%&'*+.^_`|~0", "1")], "GET https / localhost x-!#$%&'*+.^_`|~0=1"),
            ("spaces, a tab and bytes past ASCII inside a value", [.. Get, .. Field("x-a", "b c\td\u00e9 \u0080\u00ff")], "GET https / localhost x-a=b c\td\u00e9 \u0080\u00ff"),
            ("an empty value", [.. Get, .. Field("x-a", "")], "GET https / localhost x-a="),
            ("a value with spaces and tabs around it, which are no part of it (RFC 9110 5.5),", [.. Get, .. Field("x-a", " \tb c\t "), .. Field("x-b", " "), .. Field("host", "localhost "), .. Field("content-length", " 0")], "GET https / localhost x-a=b c x-b= host=localhost content-length=0"),
            ("a host and no :authority", [Method, Scheme, Path, .. Field("host", "localhost")], "GET https /  host=localhost"),
            ("a CONNECT with an :authority alone", [.. Connect, .. Authority], "CONNECT   localhost"),
            ("OPTIONS *", [0xD3, Scheme, .. PathName, 1, (byte)'*', .. Authority], "OPTIONS https * localhost"),
            ("a method of lowercase and punctuation", [.. MethodName, 5, .. "m-x!y"u8, Scheme, Path, .. Authority], "m-x!y https / localhost"),
            ("a :path of more than RFC 3986 has", [Method, Scheme, .. PathName, 11, .. "/[a]{b}|\\\""u8, 0xE9, .. Authority], "GET https /[a]{b}|\\\"\u00e9 localhost"),
            ("an address and a port in :authority", [Method, Scheme, Path, 0x50, 9, .. "[::1]:443"u8], "GET https / [::1]:443"),
            ("a name with an underscore and a host like it", [Method, Scheme, Path, 0x50, 9, .. "my_app:80"u8, .. Field("host", "my_app:80")], "GET https / my_app:80 host=my_app:80"),
        })
        {
            runner.Test($"http3/validity: control: {what} is served", () =>
            {
                var quic = new RecordingQuic();
                List<string> served = Serve(quic, withReader: false, out Task run, Describe);
                Feed(quic, 0, Headers(section), fin: true);
                quic.MarkClosed();

                Assert.True(run.IsCompletedSuccessfully && quic.ClosedWith is null && quic.Resets.Count == 0, $"refused: {string.Join(", ", quic.Resets)}, closed with 0x{quic.ClosedWith:x}");
                Assert.True(served.SequenceEqual([$"0 {expected}"]), $"the handler was handed: {string.Join(" | ", served)}");
            });
        }
    }

    // RFC 9114 4.1: trailers follow the body. No handler sees them, and a malformed one is a malformed request all the same.
    private static void RegisterTrailers(Runner runner)
    {
        byte[] opening = [.. Headers(Get), 0x00, 0x05, .. "hello"u8];
        foreach ((string what, byte[] trailers) in new[]
        {
            ("a pseudo-header", (byte[])[Path]),
            ("an unknown pseudo-header", Field(":x", "1")),
            ("a transfer-encoding field", Field("transfer-encoding", "chunked")),
            ("CR LF in a value", Field("x-a", "b\r\nc: d")),
            ("an uppercase letter in a field name", Field("X-a", "1")),
        })
        {
            runner.Test($"http3/validity: {what} in trailers resets the stream with H3_MESSAGE_ERROR, and no handler runs", () =>
            {
                var quic = new RecordingQuic();
                List<string> served = Serve(quic, withReader: false, out Task run, Describe);
                Feed(quic, 0, [.. opening, .. Headers(trailers)], fin: true);
                Feed(quic, 4, Headers(Get), fin: true);
                quic.MarkClosed();

                AssertRefused(quic, run);
                Assert.True(served.SequenceEqual(["4 GET https / localhost"]), $"the handler was handed: {string.Join(" | ", served)}");
            });

            runner.Test($"http3/validity: {what} in trailers resets the stream under a handler that reads the body, whose read fails", () =>
            {
                var quic = new RecordingQuic();
                string outcome = "never ended";
                Task run = new Http3Connection(quic).RunAsync(async (_, body) =>
                {
                    try
                    {
                        while (!(await body.ReadAsync()).IsEmpty)
                        {
                        }
                        outcome = "read the body to its end";
                    }
                    catch (IOException)
                    {
                        outcome = "failed";
                    }
                    return Http3Response.Text("ok");
                });
                Feed(quic, 0, opening, fin: false);
                Feed(quic, 0, Headers(trailers), fin: true);
                quic.MarkClosed();

                AssertRefused(quic, run);
                Assert.Equal("failed", outcome);
            });
        }

        runner.Test("http3/validity: control: a request with trailers that are well formed is served without them", () =>
        {
            foreach (bool reader in new[] { false, true })
            {
                var quic = new RecordingQuic();
                List<string> served = Serve(quic, reader, out Task run, Describe);
                Feed(quic, 0, [.. opening, .. Headers([.. Field("x-checksum", " 1 "), .. Field("te", "trailers")])], fin: true);
                quic.MarkClosed();

                Assert.True(run.IsCompletedSuccessfully && quic.ClosedWith is null && quic.Resets.Count == 0, $"refused: {string.Join(", ", quic.Resets)}, closed with 0x{quic.ClosedWith:x}");
                Assert.True(served.SequenceEqual(["0 GET https / localhost"]), $"the handler was handed: {string.Join(" | ", served)}");
            }
        });
    }

    private static void AssertRefused(RecordingQuic quic, Task run)
    {
        Assert.True(run.IsCompletedSuccessfully, $"the run loop ended as {run.Status}: {run.Exception?.GetBaseException().Message}");
        Assert.True(quic.ClosedWith is null, $"the connection was closed with 0x{quic.ClosedWith:x}");
        Assert.True(quic.Resets.SequenceEqual([(0L, H3MessageError)]), $"expected stream 0 alone reset with H3_MESSAGE_ERROR, got [{string.Join(", ", quic.Resets)}]");
    }

    private static string Describe(Http3Request request)
        => string.Join(' ', [$"{request.StreamId}", Ascii(request.Method), Ascii(request.Scheme), Ascii(request.Path), Ascii(request.Authority),
            .. request.Headers.Select(h => $"{Ascii(h.Name)}={Ascii(h.Value)}")]);
}
