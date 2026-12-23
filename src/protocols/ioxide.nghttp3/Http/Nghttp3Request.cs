using System.Buffers;

namespace ioxide.nghttp3;

/// <summary>
/// One HTTP/3 request, assembled from nghttp3's callbacks. The surface is post-QPACK BYTES
/// throughout - the library never decodes text; convert at the edge
/// (<c>Encoding.ASCII.GetString(request.Path.Span)</c>) or route by byte compare
/// (<c>request.Path.Span.SequenceEqual("/x"u8)</c>).
///
/// Every memory slices per-request storage that is guaranteed valid ONLY until the handler
/// returns: request objects, their arenas and body buffers are pooled per connection and recycled
/// the moment that contract ends - don't stash a memory past it.
/// </summary>
public sealed class Nghttp3Request
{
    public long StreamId { get; internal set; }

    /// <summary>":method" pseudo-header bytes, e.g. GET.</summary>
    public ReadOnlyMemory<byte> Method { get; internal set; }

    /// <summary>":path" pseudo-header bytes, e.g. /plaintext.</summary>
    public ReadOnlyMemory<byte> Path { get; internal set; }

    public ReadOnlyMemory<byte> Scheme { get; internal set; }
    public ReadOnlyMemory<byte> Authority { get; internal set; }

    /// <summary>Non-pseudo field lines; names arrive lowercase (h3 wire requirement), values are
    /// raw octets. Ordered and duplicate-preserving - use <c>GetAll</c> for repeatable fields.</summary>
    public KeyValueList Headers { get; } = new();

    /// <summary>Walk the request's cookies as (name, value) byte pairs - parsed on demand from
    /// the cookie field line(s), nothing stored.</summary>
    public CookieEnumerator Cookies => new(Headers);

    /// <summary>Value of one cookie by name, or false when it isn't present. Byte-level; the
    /// value slices the request's arena.</summary>
    public bool TryGetCookie(ReadOnlySpan<byte> name, out ReadOnlyMemory<byte> value)
    {
        foreach ((ReadOnlyMemory<byte> cookieName, ReadOnlyMemory<byte> cookieValue) in Cookies)
        {
            if (cookieName.Span.SequenceEqual(name))
            {
                value = cookieValue;
                return true;
            }
        }
        value = default;
        return false;
    }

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
    /// arrives without one. This is what nghttp3 reports at the end of the HEADERS, so it is
    /// settled before a handler that takes an <see cref="Nghttp3BodyReader"/> is dispatched, never
    /// changes while the body arrives, and means the same whether the body is streamed or assembled
    /// in <see cref="Body"/>.
    ///
    /// A fin sent on its own after the HEADERS normally ends a body that is empty. With the QPACK
    /// dynamic table on - <see cref="Nghttp3Options.QpackDynamicTableCapacity"/> and
    /// <see cref="Nghttp3Options.QpackBlockedStreams"/> both above 0 - it can count as no body
    /// instead: nghttp3 holds HEADERS back while they wait on the peer's encoder stream, and a fin
    /// that arrives meanwhile is handed over with them. No body bytes follow in either case.
    /// </remarks>
    public bool HasBody { get; internal set; }

    // The body as it arrives, for a handler that takes a body reader - which is how it is handed one.
    internal Nghttp3BodyReader? BodyReader { get; set; }

    // --- assembly state (reactor thread, inside ih3_read_stream) -------------------------------
    // Header bytes are copied into one growable arena as the callbacks fire (nghttp3 reclaims its
    // rcbufs when each callback returns). Only (offset, length) ranges are recorded during
    // assembly: growing the arena reallocates the array, which would strand any Memory handed out
    // earlier. Freeze() materializes the public memories once the arena is final, at dispatch.

    internal byte[] Arena = [];
    internal int ArenaUsed;
    internal (int Off, int Len) MethodR = (0, -1), PathR = (0, -1), SchemeR = (0, -1), AuthorityR = (0, -1), HostR = (0, -1);
    internal readonly List<(int NOff, int NLen, int VOff, int VLen)> HeaderRanges = [];

    // What the fields may still come to, of MaxHeaderListSize: below 0 the request is refused.
    internal long FieldsLeft;

    // Body accumulation (an assembled body): a pooled growable array, returned on recycle.
    internal byte[]? BodyArr;
    internal int BodyLen;

    internal bool HeadersDone;    // first field section decoded; later blocks are trailers (dropped)
    internal bool Complete;       // queued for dispatch
    internal bool Dispatched;     // handler invoked (streaming: request may outlive the dict entry)
    internal bool HandlerDone;    // streaming: the handler's ValueTask completed
    internal bool Detached;       // streaming: the stream closed while the handler was still running
    internal bool Refused;        // reset, never dispatched: past MaxHeaderListSize, MaxRequestBytes or MaxUnanswered
    internal bool AnsweredEarly;  // streaming: the handler finished with its body still arriving
    internal bool Pooled;         // recycled - guards double-release

    internal unsafe (int Off, int Len) Append(byte* source, int length)
    {
        if (Arena.Length - ArenaUsed < length)
        {
            int size = Math.Max(1024, Arena.Length * 2);
            while (size - ArenaUsed < length)
            {
                size *= 2;
            }
            Array.Resize(ref Arena, size);
        }

        new ReadOnlySpan<byte>(source, length).CopyTo(Arena.AsSpan(ArenaUsed));
        (int Off, int Len) range = (ArenaUsed, length);
        ArenaUsed += length;
        return range;
    }

    internal void AppendBody(ReadOnlySpan<byte> data)
    {
        if (BodyArr is null)
        {
            BodyArr = ArrayPool<byte>.Shared.Rent(Math.Max(4096, data.Length));
        }
        else if (BodyArr.Length - BodyLen < data.Length)
        {
            // In long arithmetic: doubling an array past 1 GiB overflows an int.
            byte[] grown = ArrayPool<byte>.Shared.Rent((int)Math.Min(Math.Max((long)BodyLen + data.Length, (long)BodyArr.Length * 2), Array.MaxLength));
            BodyArr.AsSpan(0, BodyLen).CopyTo(grown);
            ArrayPool<byte>.Shared.Return(BodyArr);
            BodyArr = grown;
        }

        data.CopyTo(BodyArr.AsSpan(BodyLen));
        BodyLen += data.Length;
    }

    internal void Freeze()
    {
        Method    = Slice(MethodR);
        Path      = Slice(PathR);
        Scheme    = Slice(SchemeR);
        Authority = Slice(AuthorityR);

        foreach ((int nameOffset, int nameLength, int valueOffset, int valueLength) in HeaderRanges)
        {
            Headers.Add(Arena.AsMemory(nameOffset, nameLength), Arena.AsMemory(valueOffset, valueLength));
        }
        HeaderRanges.Clear();

        if (BodyArr is not null)
        {
            Body = BodyArr.AsMemory(0, BodyLen);
        }
    }

    // What nghttp3 lets through of what RFC 9114 4.3.1 rules out: a fragment in the path, and a host that is not the :authority.
    internal bool IsMalformed => Slice(PathR).Span.Contains((byte)'#')
        || (HostR.Len >= 0 && AuthorityR.Len >= 0 && !Slice(HostR).Span.SequenceEqual(Slice(AuthorityR).Span));

    // Prepare a pooled instance for its next life. The arena array is kept (that's the point of
    // pooling) unless a pathological request grew it huge; the lists keep their capacity via Clear.
    internal void Reset(long streamId)
    {
        StreamId = streamId;
        Method = Path = Scheme = Authority = default;
        Headers.Clear();
        Body = default;
        HasBody = false;
        BodyReader = null;

        if (Arena.Length > 16 * 1024)
        {
            Arena = [];
        }
        ArenaUsed = 0;
        MethodR = PathR = SchemeR = AuthorityR = HostR = (0, -1);
        HeaderRanges.Clear();

        DropBody();

        HeadersDone = false;
        Complete = false;
        Dispatched = false;
        HandlerDone = false;
        Detached = false;
        Refused = false;
        AnsweredEarly = false;
        Pooled = false;
    }

    // Return the assembled body's buffer to the pool.
    internal void DropBody()
    {
        if (BodyArr is not null)
        {
            ArrayPool<byte>.Shared.Return(BodyArr);
            BodyArr = null;
        }
        BodyLen = 0;
    }

    private ReadOnlyMemory<byte> Slice((int Off, int Len) range) => range.Len < 0 ? default : Arena.AsMemory(range.Off, range.Len);
}
