using System.Net;

namespace ioxide;

/// <summary>
/// How a connection's write buffer absorbs a response larger than <see cref="TcpOptions.WriteSlabSize"/>.
/// </summary>
public enum WriteOverflowStrategy
{
    /// <summary>Grow the single contiguous slab (realloc + copy); the flush stays one SEND.</summary>
    Grow,

    /// <summary>
    /// Chain the connection's own segments and flush them with vectored SENDMSG (no realloc copies): one, or one per
    /// 1,024 iovecs, the most the kernel takes in one, for a response spilled into more segments than that. One flush
    /// sends int.MaxValue bytes at most: a write that would stage more before it is refused whole, with an
    /// <see cref="OutOfMemoryException"/>, as <see cref="WriteOverflowStrategy.Grow"/> refuses one past its cap.
    /// </summary>
    Segmented,
}

/// <summary>The TCP side of <see cref="ServerConfig"/>: listeners, connection pool, and the write path
/// (recv buffering is reactor machinery - see the buffer-ring knobs on <see cref="ServerConfig"/>).</summary>
public sealed record TcpOptions
{
    /// <summary>
    /// The port every reactor listens on. Each listener sets SO_REUSEPORT so the reactors can share it, and the kernel
    /// can't tell them from another process: a second server of the same user on this port, or on one of
    /// <see cref="ExtraPorts"/>, starts without an error and takes a share of the new connections. A restart with no
    /// downtime relies on that; a deploy that must not overlap stops the old process first. Another user is refused.
    /// </summary>
    public ushort Port { get; init; } = 8080;

    /// <summary>
    /// Additional listener ports (every reactor binds each one). Connections carry the port they
    /// arrived on in <see cref="TcpConnection.ListenerPort"/>, so one handler can serve several
    /// entry points (e.g. plaintext + TLS).
    /// </summary>
    public ushort[] ExtraPorts { get; init; } = [];

    /// <summary>
    /// The address the listeners bind, for <see cref="Port"/> and <see cref="ExtraPorts"/> alike. Null, the default, is
    /// every interface: 0.0.0.0, or :: under <see cref="ServerConfig.DualStack"/>. An address decides the family
    /// itself; an IPv6 one takes IPv4-mapped peers too only under DualStack, so without it :: is IPv6 only.
    /// </summary>
    public IPAddress? Address { get; init; }

    /// <summary>listen() backlog per SO_REUSEPORT listener - the accept-queue depth for connection bursts.</summary>
    public int ListenBacklog { get; init; } = 1024;

    // Per-connection write slab + connection pool cap.
    public int WriteSlabSize { get; init; } = 16 * 1024;
    public int PoolMax       { get; init; } = 1024;

    // How a response larger than WriteSlabSize is buffered: grow the slab (default) or chain the
    // connection's own segments, flushed with vectored SENDMSG.
    public WriteOverflowStrategy WriteOverflow { get; init; } = WriteOverflowStrategy.Grow;

    // Inject IORING_OP_SEND_ZC (zero-copy send) for the response path instead of IORING_OP_SEND.
    // Trades the in-kernel payload copy for page-pinning plus a second (F_NOTIF) completion per send,
    // so it only pays off for large responses - leave off for small-payload workloads. The sender is
    // chosen once per connection at accept; kTLS connections always fall back to plain SEND (the
    // kernel re-buffers to encrypt, so zero-copy buys nothing there).
    public bool ZeroCopySend { get; init; } = false;

    /// <summary>
    /// Send with MSG_WAITALL (the default): the kernel carries a short send on itself, so a flush
    /// completes as one CQE. Off, a short send completes as it is and the reactor submits the rest,
    /// which costs a completion and a submit per short send. Bound per connection at accept
    /// (<see cref="TcpConnection.SendOpFlags"/>); the kTLS handoff turns it off for its connection
    /// either way, since kTLS rejects the flag.
    /// </summary>
    public bool SendWaitAll { get; init; } = true;

    // Per-connection SPSC recv queue depth (power of two), about 24 bytes a slot. Each queued delivery
    // holds one of the reactor's recv buffers until the handler reads it, so one connection can hold this
    // many of RecvSlots. A handler that falls behind slows its peer down: once RecvQueuePauseAt deliveries
    // are queued the connection's recv is cancelled, and what the peer sends waits in the socket, under
    // TCP's flow control, until the handler has read the queue down to RecvQueueResumeAt and the recv is
    // armed again. What the cancelled recv still brings is queued past RecvQueuePauseAt; one that brings
    // more than the queue has left overflows it, which drops the delivery that did not fit and closes the
    // connection, reported by its readers as an error (TcpConnection.RecvOverflowed). On Linux 6.14 a
    // running recv can bring about 99 completions in one batch (three rounds of the kernel's 33), as can
    // one armed again with data waiting: leave about 100 entries past RecvQueuePauseAt, and past
    // RecvQueueResumeAt. The defaults leave 96 and 112. The queue is sized up front for every
    // connection, pooled ones included. These three apply to the shared ring only: in incremental mode
    // (ServerConfig.Incremental) a connection's queue is sized from IncrementalOptions.RecvSlots, holds a
    // delivery per buffer of its ring at most, and never overflows; its recv waits for a buffer once the
    // handler holds them all, and pauses nothing.
    public int RecvQueueEntries { get; init; } = 128;

    // Deliveries queued at which a connection's recv pauses (above). 0 < RecvQueueResumeAt < this < RecvQueueEntries.
    public int RecvQueuePauseAt { get; init; } = 32;

    // Deliveries queued at or under which a paused recv is armed again, as the handler reads (above).
    public int RecvQueueResumeAt { get; init; } = 16;

    /// <summary>
    /// Close a connection whose read has waited this long for the peer. 0 disables. To end one for its handler sooner,
    /// call <see cref="TcpConnection.Abort()"/>: its socket is finished gracefully, and this bounds that too, once the FIN
    /// is out. The FIN waits for the sends still out, which <see cref="SendTimeoutMs"/> bounds.
    ///
    /// What it defends: a peer that connects and goes quiet holds an fd, a pooled
    /// <see cref="TcpConnection"/> with its native write slab, and a recv queue - and in
    /// incremental mode a registered buffer ring plus a gid, which is capped, so an idle
    /// connection at the cap converts directly into shed accepts.
    ///
    /// Enforced on the reactor's ticker, so the granularity is the tick (~250 ms) and a connection
    /// closes at the first tick after its deadline rather than exactly on it.
    /// </summary>
    /// <remarks>
    /// The clock runs only while a read is parked with nothing buffered, so a handler busy answering
    /// a request is never timed out. Bytes in either direction restart it, and a flush in flight
    /// holds it - <see cref="SendTimeoutMs"/> governs that. A protocol that keeps a read parked
    /// while its handlers work, like HTTP/2's frame loop, is bounded as before: a response slower
    /// than this, to a peer that sends nothing meanwhile, is cut. It also bounds how long a peer
    /// has to close after its handler returns or <see cref="TcpConnection.Abort()"/>, counted from the
    /// FIN: a peer still reading the end of the answer then, and sending meanwhile, is reset.
    /// </remarks>
    public int ReadTimeoutMs { get; init; } = 60_000;

    /// <summary>
    /// Close a connection whose flush has been in flight for this long, or whose peer has left sent data
    /// unacknowledged, or its window shut, for this long. 0 disables both. To end one for its handler sooner,
    /// call <see cref="TcpConnection.Abort()"/>: its send goes on to the peer, and this bounds it.
    ///
    /// What it defends: a peer that stops reading. Its window shuts, the socket send buffer fills,
    /// and the SEND never completes - so <c>FlushAsync</c> parks forever, holding the connection,
    /// its slab and the handler's state. TCP will not end it either: a zero window is legitimate
    /// and a peer can hold one indefinitely. Nothing else in the stack bounds this.
    /// </summary>
    /// <remarks>
    /// This is the deadline for the WHOLE flush, not for progress within it, because MSG_WAITALL
    /// (the default - see <see cref="SendWaitAll"/>) coalesces a flush into a single completion, or a
    /// <see cref="WriteOverflowStrategy.Segmented"/> one spilled past 1,024 iovecs into one per 1,024:
    /// there is no per-chunk signal to measure progress against. The clock starts once per flush, not
    /// at each of those completions, nor at each short send with MSG_WAITALL off. So set it against the
    /// slowest legitimate full response, not against a stall - a large body over a slow link is the
    /// false positive to watch for.
    ///
    /// It is deliberately not folded into <see cref="ReadTimeoutMs"/>: a peer that keeps SENDING
    /// while it has stopped READING restarts the read clock on every inbound completion, so it
    /// never fires while that connection's send is wedged. Duplex protocols - a websocket written
    /// from a background task is the reported case - need this clock and are not covered by the
    /// other one.
    ///
    /// It also bounds a flush still draining when the peer closes: that connection is held, fd and
    /// slab, until its send completes, exactly like a live one - so with 0 nothing bounds that either.
    ///
    /// The listeners also carry this value as TCP_USER_TIMEOUT, which accepted connections inherit: the
    /// kernel aborts a connection whose peer has left sent data unacknowledged, or kept its window shut
    /// with data waiting, for that long. That covers two cases the flush deadline can't see. A stream of
    /// small flushes completes every one of them into the send buffer, so a peer that stopped reading,
    /// or vanished, would hold the connection until that buffer filled, or for TCP's own retries, about
    /// 15 minutes. And with <see cref="ZeroCopySend"/> a send completes only once the kernel lets go of
    /// the slab, which the sweep's shutdown doesn't make it do. The cost: a peer whose network drops for
    /// longer than this while data is in flight is cut, and what was flushed but not yet sent is lost,
    /// as when the flush deadline cuts a connection.
    /// </remarks>
    public int SendTimeoutMs { get; init; } = 60_000;

    /// <summary>
    /// Lets a reactor hand a socket it accepts to another made from the same <see cref="ServerConfig"/> object that is at least
    /// 2 ms less behind, which sets the connection up and runs its handler, a TLS handshake included, from the start.
    /// Off, the default, leaves every connection on the reactor the kernel gave it to. Reactors made from a copy of the
    /// config, even an equal one (<c>config with { ... }</c>), are another server, and balance only among themselves.
    ///
    /// The kernel spreads new connections over the reactors by a hash of their addresses, whatever each one's load. With this
    /// on, the reactor that accepts one looks at one other, each in turn, and compares how far behind the two are: how long a
    /// reactor's last pass over its completions took, and a tenth of a millisecond for each that the present one found
    /// waiting; for the other, how long it has been in that one too. A server with little to do hands few on.
    /// </summary>
    /// <remarks>
    /// It places new connections only: one placed stays where it is, however busy it turns. What one asks for shows only while
    /// it is in use, so not while it is new, nor once it is quiet, not used for three seconds. So two limits hold. Of the
    /// connections it was handed within three seconds, a reactor has at most a sixteenth of those it has that are not quiet,
    /// and eight more. And it is handed none while it has an eighth more quiet ones than the reactors have on average, and
    /// eight more, if as many of its quiet ones were handed to it. Without them, where clients connect ahead of use, a reactor
    /// that looks idle would end up with far more than its share, and be swamped once they all start. Connections in light use
    /// for long that then all turn busy at once can still do that to it.
    ///
    /// It works among the reactors that <see cref="ServerConfig.ReactorCount"/> covers, so not at its default of 1. In
    /// incremental mode one with <see cref="IncrementalOptions.MaxConnections"/> open is handed nothing, and hands all it
    /// accepts to the one it looks at if that has room, whatever those limits. One that is stopping is handed nothing, nor is
    /// one that has run out of buffers in <see cref="ServerConfig.RecvSlots"/>'s ring.
    /// </remarks>
    public bool AcceptBalance { get; init; }
}
