namespace ioxide.http2;

/// <summary>Per-connection knobs for <see cref="Http2Connection"/>.</summary>
public sealed record Http2Options
{
    /// <summary>
    /// Ceiling on one request's body. A body arrives as a stream of DATA frames with no length known
    /// up front, so this is what bounds the arena a single stream can grow. It stops applying when the
    /// handler takes a body reader - there is no arena for it to bound.
    /// </summary>
    public int MaxRequestBytes { get; init; } = 8 * 1024 * 1024;

    /// <summary>Largest frame payload we will accept, and advertise. RFC 9113 floor is 16384.</summary>
    public int MaxFrameSize { get; init; } = 16384;

    /// <summary>
    /// Flow-control window advertised per stream, and enforced: how much of one request's body the
    /// peer may send ahead of the credit the server gives back. A DATA frame past it resets its
    /// stream with FLOW_CONTROL_ERROR (RFC 9113 6.9). A buffered body is credited as it arrives, a
    /// streamed one as its handler reads it, so a handler that stops reading holds one window and
    /// stalls only its own upload. The credit goes back in steps of a quarter of this, and of at most
    /// 65,535 bytes, the window a peer counts until it has applied the SETTINGS (RFC 9113 6.9.2): one
    /// WINDOW_UPDATE per step rather than per DATA frame, with the peer never out of window while the
    /// handler keeps reading.
    ///
    /// The connection's own window is opened to 2^31-1 right behind the server's SETTINGS and kept
    /// there, so what bounds a connection's request bodies in flight is
    /// <see cref="MaxConcurrentStreams"/> times this. Below the RFC's 65,535 a stream is held to it
    /// only once the peer has acknowledged the SETTINGS, since until then it may size the stream at
    /// 65,535 (RFC 9113 6.9.3).
    /// </summary>
    public int InitialWindowSize { get; init; } = 256 * 1024;

    /// <summary>
    /// Streams the peer may have open at once. Advertised in SETTINGS <em>and</em> enforced: past
    /// this, a new stream is refused with REFUSED_STREAM rather than allocated. It was advisory
    /// once, which made "open a stream, reset it, repeat" (CVE-2023-44487) cost the server an
    /// arena per cycle and the peer nothing.
    ///
    /// It also bounds a connection's request bodies in flight: this many streams times
    /// <see cref="InitialWindowSize"/>, since the connection's window is not the limit.
    /// </summary>
    public int MaxConcurrentStreams { get; init; } = 100;

    /// <summary>
    /// Ceiling on one request's header block, accumulated across HEADERS and every CONTINUATION
    /// that follows it, and on what its blocks decode to.
    ///
    /// <see cref="MaxFrameSize"/> bounds one frame; nothing bounds how many CONTINUATION frames a
    /// peer may send, so without this a HEADERS that never sets END_HEADERS grows the block until
    /// the process dies - the CONTINUATION flood. Exceeding it is a CONNECTION error, not a stream
    /// one, because a block that stops being decoded desynchronises HPACK for everything after it.
    ///
    /// One byte of HPACK can stand for a whole table entry, so the size a block arrives at says little
    /// about what it costs - the HPACK bomb. What it decodes to is measured as RFC 9113 6.5.2 does:
    /// each field's name and value plus 32 bytes, across all of a request's blocks. Past that the
    /// stream is reset with ENHANCE_YOUR_CALM, as a block decoded whole leaves HPACK in step. So a
    /// connection's headers hold at most <see cref="MaxConcurrentStreams"/> times this.
    /// </summary>
    public int MaxHeaderListSize { get; init; } = 64 * 1024;

    /// <summary>
    /// Requests after which a client is asked to come back on a new connection; 0, the default, for no limit. A
    /// GOAWAY(NO_ERROR) follows the next answer then, and the client opens its next requests elsewhere.
    ///
    /// A connection stays on the reactor that accepted it, so a client that keeps one busy keeps that reactor busy. A new
    /// one is placed afresh, for a reconnect, and over TLS a handshake, each time.
    /// </summary>
    /// <remarks>
    /// Set it far above the number of requests a client has going at once, as some clients fail requests at a GOAWAY,
    /// whichever server sends it. Python's httpx, and Java's HttpClient before 17.0.17, 21.0.8 and 24, fail those in flight;
    /// Go's net/http those with a body it can't send twice; Node.js 18, Chrome 150 and Rust's hyper-util some they were
    /// about to send. Go and Java also open a connection for each request that waits for one then, not one for all.
    ///
    /// The server does not close the connection for it: requests the client sent before it read the GOAWAY are served, and
    /// so is a client that ignores it. Most clients close it once they have their answers. Some leave it open and unused, as
    /// Java 21's and 25's do, until <c>TcpOptions.ReadTimeoutMs</c> ends it like any quiet connection. With that at 0 those
    /// pile up; with it on, a last answer that is silent for longer is cut.
    ///
    /// Requests are counted by stream id, so a client whose first is not stream 1 draws the GOAWAY a few requests early.
    /// </remarks>
    public int MaxRequestsPerConnection { get; init; }

    /// <summary>
    /// Age in milliseconds past which the same GOAWAY follows a connection's next answer; 0, the default, for no limit.
    /// An idle connection draws none. See <see cref="MaxRequestsPerConnection"/>.
    /// </summary>
    public int MaxConnectionAgeMs { get; init; }

    /// <summary>
    /// Told of each request whose handler throws, with the request and what it threw. The stack
    /// still ends the request as it would without it: a 500 while its headers are unsent, a reset
    /// stream once they are out. Without one, the fault is written to stderr, as it always was.
    /// </summary>
    /// <remarks>
    /// It runs on the connection's reactor thread, so it must not block, and the request is valid
    /// only until it returns, as it is for the handler. What it throws is dropped: the request
    /// still has to be ended. It can also be told of the stack's own failure to finish a response
    /// once its handler has returned - a transport that refused the write, say - as stderr was. A
    /// handler that cannot finish its response need not throw to have the stream reset -
    /// <see cref="Http2ResponseWriter.ResetStreamAsync"/> does that, and is no fault.
    /// </remarks>
    public Action<Http2Request, Exception>? OnHandlerFault { get; init; }
}
