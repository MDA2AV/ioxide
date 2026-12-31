namespace ioxide.nghttp3;

/// <summary>
/// Tunables for one <see cref="Nghttp3Connection"/>. The defaults match nghttp3's own (dynamic
/// table off) - the benchmark-lean profile; browser-facing deployments with fat repeated headers
/// (cookies, real user-agents) should enable the dynamic table.
/// </summary>
public sealed record Nghttp3Options
{
    internal static readonly Nghttp3Options Default = new();

    /// <summary>
    /// QPACK dynamic-table capacity in bytes, advertised to the peer in SETTINGS. 0 (default)
    /// disables it: peers must encode every header with static-table references and literals -
    /// simple and stateless, but repeated custom headers resend in full every request. A nonzero
    /// capacity (4096 is the conventional choice) lets peers compress repeated headers to
    /// ~2-byte table references at the cost of that much table memory per connection plus the
    /// insert/acknowledge bookkeeping (nghttp3 handles all of it).
    /// </summary>
    public long QpackDynamicTableCapacity { get; init; }

    /// <summary>
    /// How many of the peer's header blocks may wait on a not-yet-acknowledged dynamic-table
    /// insertion (bounds the QPACK-level head-of-line blocking a nonzero capacity introduces).
    /// 0 with a nonzero capacity means peers may insert but never send a blocked reference;
    /// 100 is a conventional value when the table is on.
    /// </summary>
    public long QpackBlockedStreams { get; init; }

    /// <summary>
    /// Ceiling on one request's body when it is assembled whole. An upload arrives as DATA frames
    /// with no length known up front, so this is what bounds the buffer a single stream can grow: a
    /// body past it is reset with H3_EXCESSIVE_LOAD and never dispatched. It does not apply when the
    /// handler takes a body reader, where one flow-control window bounds the memory instead.
    /// </summary>
    public int MaxRequestBytes { get; init; } = 8 * 1024 * 1024;

    /// <summary>
    /// Ceiling on one request's fields, and on its trailers, measured as RFC 9114 4.2.2 does: each one's
    /// name and value plus 32 bytes. A single byte can stand for a whole entry of a QPACK table, so the size
    /// a section arrives at says little about what it costs. The client is told of the limit. Past it the
    /// stream is reset with H3_EXCESSIVE_LOAD, and the handler does not run, or for trailers its read of the
    /// body fails. nghttp3 has a limit of its own for one field, whatever this is set to: a name of more than
    /// 256 bytes or a value of more than 64 KiB closes the connection with H3_INTERNAL_ERROR.
    /// </summary>
    public int MaxHeaderListSize { get; init; } = 64 * 1024;

    /// <summary>
    /// Told of each request whose handler throws, with the request and what it threw. The stack
    /// still ends the request as it would without it: a 500 while its headers are unsent, a reset
    /// stream once they are out. Without one, the fault is written to stderr.
    /// </summary>
    /// <remarks>
    /// It runs on the connection's reactor thread, so it must not block, and the request is valid
    /// only until it returns, as it is for the handler. What it throws is dropped: the request
    /// still has to be ended. It can also be told of the stack's own failure to complete a streamed
    /// response once its handler has returned. A handler that cannot
    /// finish its response need not throw to have the stream reset -
    /// <see cref="Nghttp3ResponseWriter.ResetStreamAsync"/> does that, and is no fault.
    /// </remarks>
    public Action<Nghttp3Request, Exception>? OnHandlerFault { get; init; }
}
