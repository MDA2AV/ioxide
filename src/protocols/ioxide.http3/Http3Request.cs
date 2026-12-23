using System.Buffers;
using System.Globalization;
using System.Text;

namespace ioxide.http3;

/// <summary>
/// One HTTP/3 request - post-QPACK BYTES throughout, mirroring the ioxide.nghttp3 surface: route
/// by byte compare (<c>req.Path.Span.SequenceEqual("/x"u8)</c>) or decode at the edge. Every
/// memory slices a per-request buffer valid only until the handler returns, and a request whose
/// body arrived whole is itself reused for a later stream on the same connection after that.
/// </summary>
public sealed class Http3Request
{
    public long StreamId { get; internal set; }

    public ReadOnlyMemory<byte> Method { get; internal set; }
    public ReadOnlyMemory<byte> Path { get; internal set; }
    public ReadOnlyMemory<byte> Scheme { get; internal set; }
    public ReadOnlyMemory<byte> Authority { get; internal set; }

    /// <summary>Non-pseudo headers; names lowercase (h3 wire requirement), values raw octets.</summary>
    public List<(ReadOnlyMemory<byte> Name, ReadOnlyMemory<byte> Value)> Headers { get; } = [];

    /// <summary>Whole body, assembled before dispatch - empty when the handler takes a body reader.</summary>
    public ReadOnlyMemory<byte> Body { get; internal set; }

    /// <summary>
    /// False when the stream's fin came with its HEADERS frame, as a GET's does, so no body
    /// follows. True when it did not: the body is the DATA up to the fin, whether or not a
    /// <c>content-length</c> announced it, and it may still turn out empty.
    /// </summary>
    /// <remarks>
    /// <c>content-length</c> cannot answer this. HTTP/3 does not require it, and a body of unknown
    /// length - one <c>HttpClient</c> streams, or <c>fetch</c> sends from a <c>ReadableStream</c> -
    /// arrives without one. This is decided at the end of the HEADERS, by the test nghttp3 makes
    /// for ioxide.nghttp3 - did the fin come with them - so the two stacks agree while nghttp3's
    /// QPACK dynamic table is off, as it is by default. It is settled before a handler that takes
    /// an <see cref="Http3BodyReader"/> is dispatched, never changes while the body arrives, and
    /// means the same whether the body is streamed or assembled in <see cref="Body"/>. A fin sent on
    /// its own after the HEADERS ends a body that is empty.
    /// </remarks>
    public bool HasBody { get; internal set; }

    // The body as it arrives, for a handler that takes a body reader - which is how it is handed one.
    internal Http3BodyReader? BodyReader { get; set; }

    // --- assembly (reactor thread; same arena/ranges design as the nghttp3 layer: only offsets
    //     are recorded while the arena can still grow, memories materialize at Freeze) ---

    internal byte[] Arena = [];
    internal int ArenaUsed;
    internal (int Off, int Len) MethodR = (0, -1), PathR = (0, -1), SchemeR = (0, -1), AuthorityR = (0, -1);
    internal readonly List<(int NOff, int NLen, int VOff, int VLen)> HeaderRanges = [];
    internal MemoryStream? BodyBuffer;

    // The DATA payload content-length still owes: -1 without one, -2 for an invalid or repeated one.
    internal long ContentLengthLeft = -1;

    // A field no request may carry, or a pseudo-header out of place or missing: the stream is refused
    // once the section is decoded, never dispatched.
    internal bool Malformed;

    // The section that opens the request is in: later ones are trailers, which are checked and not kept.
    internal bool HeadersDone;

    // What the fields may still come to, of MaxHeaderListSize: below 0 the request is refused.
    internal long FieldsLeft = Http3Options.Default.MaxHeaderListSize;

    private (int Off, int Len) _hostR = (0, -1);

    // The QPACK decoder lands every decoded field here; pseudo-headers route by byte compare.
    internal void AddField(ReadOnlySpan<byte> name, ReadOnlySpan<byte> value)
    {
        bool pseudo = name.Length > 0 && name[0] == (byte)':';
        if (!pseudo)
        {
            value = value.Trim(" \t"u8);   // RFC 9110 5.5: what is around a value is no part of it
        }
        if (HeadersDone)
        {
            Malformed |= pseudo || IsMalformedField(name, value);   // RFC 9114 4.3: no pseudo-header in trailers
            return;
        }

        FieldsLeft -= name.Length + value.Length + 32;
        if (FieldsLeft < 0)
        {
            return;   // refused once decoded, so there is nothing to keep it for
        }

        if (pseudo)
        {
            if      (name.SequenceEqual(":method"u8))    Pseudo(ref MethodR, value, MethodBytes);
            else if (name.SequenceEqual(":path"u8))      Pseudo(ref PathR, value, PathBytes);
            else if (name.SequenceEqual(":scheme"u8))    Pseudo(ref SchemeR, value, SchemeBytes);
            else if (name.SequenceEqual(":authority"u8)) Pseudo(ref AuthorityR, value, AuthorityBytes);
            else Malformed = true;
            return;
        }

        Malformed |= IsMalformedField(name, value);
        (int Off, int Len) nr = Append(name);
        (int Off, int Len) vr = Append(value);
        HeaderRanges.Add((nr.Off, nr.Len, vr.Off, vr.Len));

        if (name.SequenceEqual("host"u8))
        {
            Malformed |= _hostR.Len >= 0 || value.IsEmpty || value.IndexOfAnyExcept(AuthorityBytes) >= 0;
            _hostR = vr;
        }
        else if (name.SequenceEqual("content-length"u8))
        {
            // Digits only, each byte checked since TryParse lets a trailing NUL through. A repeated one
            // is refused even when the values agree, as nghttp3 does.
            ContentLengthLeft = ContentLengthLeft == -1
                && value.IndexOfAnyExceptInRange((byte)'0', (byte)'9') < 0
                && long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out long length)
                    ? length
                    : -2;
        }
    }

    // RFC 9114 4.3: each at most once, and ahead of every regular field.
    private void Pseudo(ref (int Off, int Len) range, ReadOnlySpan<byte> value, SearchValues<byte> allowed)
    {
        Malformed |= range.Len >= 0 || HeaderRanges.Count > 0 || value.IndexOfAnyExcept(allowed) >= 0;
        range = Append(value);
    }

    /// <summary>
    /// The section that opens the request is in, and has to have held what RFC 9114 4.3.1 requires: a :method, a :scheme,
    /// a :path from its first slash, or "*" for OPTIONS, and an :authority or a host, the same in both if it has the two.
    /// A CONNECT has a :method and an :authority alone (4.4).
    /// </summary>
    internal void EndHeaders()
    {
        HeadersDone = true;
        ReadOnlySpan<byte> method = Slice(MethodR).Span, path = Slice(PathR).Span;
        Malformed |= _hostR.Len >= 0 && AuthorityR.Len >= 0 && !Slice(_hostR).Span.SequenceEqual(Slice(AuthorityR).Span);
        if (method.SequenceEqual("CONNECT"u8))
        {
            Malformed |= AuthorityR.Len <= 0 || SchemeR.Len >= 0 || PathR.Len >= 0;
            return;
        }
        Malformed |= method.IsEmpty || SchemeR.Len <= 0 || (AuthorityR.Len < 0 ? _hostR.Len < 0 : AuthorityR.Len == 0)
            || !(path.StartsWith((byte)'/') || (path.SequenceEqual("*"u8) && method.SequenceEqual("OPTIONS"u8)));
    }

    // What nghttp3 takes in each: a method is a token (RFC 9110 9.1), a scheme and an authority are RFC 3986's, but for the
    // userinfo RFC 9114 4.3.1 rules out. Browsers send more in a path than RFC 3986 has, but no "#": a path and its query end at one.
    private static readonly SearchValues<byte> MethodBytes = SearchValues.Create("!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"u8);
    private static readonly SearchValues<byte> SchemeBytes = SearchValues.Create("+-.0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"u8);
    private static readonly SearchValues<byte> AuthorityBytes = SearchValues.Create("!$%&'()*+,-.:;=[]_~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"u8);
    private static readonly SearchValues<byte> PathBytes = SearchValues.Create([.. Enumerable.Range(0x21, 0xDF).Where(b => b is not ('#' or 0x7F)).Select(b => (byte)b)]);

    // RFC 9110 5.6.2, in the lowercase HTTP/3 has names in.
    private static readonly SearchValues<byte> NameBytes = SearchValues.Create("!#$%&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyz"u8);

    // RFC 9110 5.5: no control character but a tab.
    private static readonly SearchValues<byte> NotInValue = SearchValues.Create([.. Enumerable.Range(0, 0x20).Where(b => b != '\t').Select(b => (byte)b), 0x7F]);

    /// <summary>
    /// RFC 9114 10.3: a name or a value of characters it may not have, as an HTTP/1.1 hop would read "x-a: b\r\nc: d" as
    /// two fields. 4.2: a connection-specific field, which the framing replaced, or a te of anything but "trailers".
    /// </summary>
    private static bool IsMalformedField(ReadOnlySpan<byte> name, ReadOnlySpan<byte> value)
    {
        if (name.IsEmpty || name.IndexOfAnyExcept(NameBytes) >= 0 || value.IndexOfAny(NotInValue) >= 0)
        {
            return true;
        }

        return name.Length switch
        {
            2  => name.SequenceEqual("te"u8) && !Ascii.EqualsIgnoreCase(value, "trailers"u8),   // as nghttp3 compares it
            7  => name.SequenceEqual("upgrade"u8),
            10 => name.SequenceEqual("connection"u8) || name.SequenceEqual("keep-alive"u8),
            16 => name.SequenceEqual("proxy-connection"u8),
            17 => name.SequenceEqual("transfer-encoding"u8),
            _  => false,
        };
    }

    private (int Off, int Len) Append(ReadOnlySpan<byte> data)
    {
        if (Arena.Length - ArenaUsed < data.Length)
        {
            int size = Math.Max(1024, Arena.Length * 2);
            while (size - ArenaUsed < data.Length)
            {
                size *= 2;
            }
            Array.Resize(ref Arena, size);
        }

        data.CopyTo(Arena.AsSpan(ArenaUsed));
        (int Off, int Len) range = (ArenaUsed, data.Length);
        ArenaUsed += data.Length;
        return range;
    }

    internal void Freeze()
    {
        Method    = Slice(MethodR);
        Path      = Slice(PathR);
        Scheme    = Slice(SchemeR);
        Authority = Slice(AuthorityR);

        foreach ((int nOff, int nLen, int vOff, int vLen) in HeaderRanges)
        {
            Headers.Add((Arena.AsMemory(nOff, nLen), Arena.AsMemory(vOff, vLen)));
        }
        HeaderRanges.Clear();

        if (BodyBuffer is not null)
        {
            Body = BodyBuffer.GetBuffer().AsMemory(0, (int)BodyBuffer.Length);
            BodyBuffer = null;
        }
    }

    private ReadOnlyMemory<byte> Slice((int Off, int Len) r) => r.Len < 0 ? default : Arena.AsMemory(r.Off, r.Len);

    // Not above the inline-body limit, so a response body that waits for send capacity never points into a kept arena.
    internal const int MaxPooledArena = 4 * 1024;

    // Grew nothing a pooled request should keep: lists past this were a peer's thousands of header lines.
    internal bool IsSmall => Headers.Capacity <= 64 && HeaderRanges.Capacity <= 64;

    /// <summary>Fresh for the next stream, keeping the arena and both lists' capacity.</summary>
    internal void Reset()
    {
        StreamId = 0;
        Method = Path = Scheme = Authority = Body = default;
        HasBody = false;
        Headers.Clear();
        BodyReader = null;

        if (Arena.Length > MaxPooledArena)
        {
            Arena = [];
        }
        ArenaUsed = 0;
        MethodR = PathR = SchemeR = AuthorityR = (0, -1);
        HeaderRanges.Clear();
        BodyBuffer = null;
        ContentLengthLeft = -1;
        HeadersDone = false;
        _hostR = (0, -1);
    }
}

/// <summary>
/// One HTTP/3 response: status, headers, in-memory body - bytes throughout. Everything is encoded
/// and handed to the QUIC engine synchronously at submit, so the memories can be pooled or static.
/// A response kept past its handler has to own them: a request's are reused for a later stream.
/// </summary>
public sealed class Http3Response
{
    public int Status { get; init; } = 200;
    public List<(ReadOnlyMemory<byte> Name, ReadOnlyMemory<byte> Value)> Headers { get; } = [];
    public ReadOnlyMemory<byte> Body { get; init; }

    // The encoded HEADERS frame for this response - QPACK field section, content-length and the
    // DATA frame header - kept because none of it can change once the response is built. A hot
    // handler reuses one response instance for every request, so encoding it per request is pure
    // repetition. Guarded by the shape it was built from, so a mutated response re-encodes.
    internal byte[]? EncodedHead;
    internal int EncodedHeadLen;
    internal int EncodedForStatus = -1;
    internal int EncodedForHeaderCount = -1;
    internal int EncodedForBodyLength = -1;

    internal bool HeadIsValid =>
        EncodedHead is not null && EncodedForStatus == Status
        && EncodedForHeaderCount == Headers.Count && EncodedForBodyLength == Body.Length;

    private static readonly byte[] ContentTypeName = "content-type"u8.ToArray();
    private static readonly byte[] TextPlainValue  = "text/plain; charset=utf-8"u8.ToArray();

    /// <summary>Convenience for text bodies: UTF-8 encodes and stamps content-type.</summary>
    public static Http3Response Text(string body, int status = 200)
    {
        var response = new Http3Response
        {
            Status = status,
            Body = System.Text.Encoding.UTF8.GetBytes(body),
        };

        response.Headers.Add((ContentTypeName, TextPlainValue));

        return response;
    }
}
