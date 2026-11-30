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
    /// <remarks>
    /// Above 0, a malformed request whose fields waited on the peer's encoder stream still closes the
    /// connection with H3_MESSAGE_ERROR: nghttp3 reports it while it reads the encoder stream, without
    /// saying which request it was. At 0 no request waits, so every malformed one resets its own stream.
    /// </remarks>
    public long QpackBlockedStreams { get; init; }

    /// <summary>
    /// Ceiling on one request's body when it is assembled whole. An upload arrives as DATA frames
    /// with no length known up front, so this is what bounds the buffer a single stream can grow: a
    /// body past it is reset with H3_EXCESSIVE_LOAD and never dispatched. It does not apply when the
    /// handler takes a body reader, where one flow-control window bounds the memory instead.
    /// </summary>
    public int MaxRequestBytes { get; init; } = 8 * 1024 * 1024;

    /// <summary>
    /// Told of each request whose handler throws, with the request and what it threw. The stack
    /// still ends the request as it would without it: a 500 while its headers are unsent, a reset
    /// stream once they are out. Without one, the fault is written to stderr, as it always was.
    /// </summary>
    /// <remarks>
    /// It runs on the connection's reactor thread, so it must not block, and the request is valid
    /// only until it returns, as it is for the handler. What it throws is dropped: the request
    /// still has to be ended. It can also be told of the stack's own failure to complete a
    /// streamed response once its handler has returned, as stderr was. A handler that cannot
    /// finish its response need not throw to have the stream reset -
    /// <see cref="Nghttp3ResponseWriter.ResetStreamAsync"/> does that, and is no fault.
    /// </remarks>
    public Action<Nghttp3Request, Exception>? OnHandlerFault { get; init; }
}
