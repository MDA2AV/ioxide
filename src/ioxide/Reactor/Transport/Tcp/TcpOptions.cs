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
    /// The most requests a connection serves: its protocol ends it gracefully after the one that reaches this, and the
    /// client comes back on a new connection. 0, the default, sets no limit. ioxide parses no protocol, so the protocol
    /// counts them (<see cref="TcpConnection.CountRequest"/>): <c>ioxide.http2</c>, given the connection or one of
    /// ioxide's pipes, counts each stream, and at the last sends GOAWAY, serves the streams up to it and closes; an HTTP/1
    /// server answers the last with <c>Connection: close</c>. ioxide closes nothing for it itself.
    /// </summary>
    /// <remarks>
    /// A new connection is placed afresh: by the kernel, over the reactors' listeners, and with accept balancing
    /// (<c>BalanceAccepts</c>) away from a busy reactor. So clients that keep their connections for long come back now
    /// and then as new ones, and their load spreads over the reactors with time, which placing them once can't do. The
    /// cost is a reconnect each time: a TCP handshake, and a TLS one.
    /// </remarks>
    public int MaxRequestsPerConnection { get; init; }

    /// <summary>
    /// The age, in milliseconds from its accept, past which a connection's next request is its last, ended as for
    /// <see cref="MaxRequestsPerConnection"/>, which says what that is for. 0, the default, sets no limit. It is looked
    /// at as a request is counted, with no clock of its own: a connection idle past it stays until its next request, or
    /// until <see cref="ReadTimeoutMs"/> closes it.
    /// </summary>
    public int MaxConnectionAgeMs { get; init; }

    /// <summary>
    /// Let a busy reactor give connections to one that is not, among those sharing the <see cref="ServerConfig"/>. Off by
    /// default.
    ///
    /// The kernel spreads connections over the reactors as they connect, before any of them has asked for anything.
    /// When the busy ones happen to be on a few reactors, the others' cores stay unused: with two of four reactors'
    /// connections silent, a server does half of what it could. With this on, the reactors look at their loads
    /// together, every <see cref="RebalanceIntervalMs"/>: each reads how busy it was over the same two ticks (~250 ms
    /// each), on a CPU or kept from waiting for completions. The busiest is then paired with the idlest, the next
    /// busiest with the next idlest, and so on, while the one is busy three quarters or more and the other 30 points
    /// less, and each gives its taker connections worth half the difference, and no more than that share of them. While
    /// a look pairs anyone the next follows three ticks later, and spreading one reactor's load over N takes about
    /// log2(N) of those. A connection that alone keeps a reactor busy stays: it can't be split. Nothing moves between
    /// reactors that are all busy, however unevenly.
    /// </summary>
    /// <remarks>
    /// A connection moves as TCP has it, whatever protocol is on it, and the peer notices nothing: while a read of its
    /// handler's waits, everything received has been handed back and nothing is being sent. So what a handler may no longer
    /// do is take it for granted that it resumes on the same reactor after a read, or after a flush or a file read that a
    /// read waits beside (and an HTTP/2 request handler, whose connection reads beside it, after any wait on its request or
    /// response); a file read asked for while the connection is between two reactors resumes on the one it is leaving:
    /// <list type="bullet">
    /// <item>What belongs to a reactor (a cache, a service, <see cref="TcpConnection.Reactor"/> as read before the move,
    /// which is the reactor the connection was accepted on) is taken from <see cref="Reactor.Current"/> afterwards, not
    /// kept across it; a pooled resource is rented with <c>RingPool&lt;T&gt;.RentAsync()</c>, which takes the pool of the
    /// reactor it runs on. Code that keeps the reactor so as to get back to the connection's keeps
    /// <see cref="TcpConnection.RingHost"/> instead, and switches to that.</item>
    /// <item>A handler that has to keep it, through a transaction over several reads say, sets
    /// <see cref="TcpConnection.Pinned"/> meanwhile.</item>
    /// <item>Flushes need none of this. One asked for on any thread, also while a read of the connection waits, as a
    /// broadcast to its websocket or a timer of the reactor it was accepted on asks for one, is sent by the reactor serving
    /// the connection by then: one asked for while the connection is between two reactors, by the reactor it comes to.</item>
    /// <item>An HTTP/2 stack over a pipe of another kind than ioxide's, such as one the application wraps around ours,
    /// can't see the connection. <c>ioxide.http2</c> follows it all the same when the wrapper passes ioxide's pipe's host
    /// through (<see cref="IRingHostedPipe"/>), or when it is given the connection's host
    /// (<c>new Http2Connection(pipe, conn.RingHost)</c>). Given none, a stack stays on the reactor it began on, the busy
    /// one a move leaves, so its connection is pinned: each read is completed on the connection's reactor and goes on on
    /// the stack's, and a peer that sends faster than that reactor reads fills the connection's recv queue to
    /// <see cref="RecvQueuePauseAt"/>, which pauses its recv: the peer is slowed down to the stack's pace. Such a stack
    /// also ends with the reactor it began on. Given the connection or one of ioxide's two pipes, the stacks follow their
    /// connection. After a client's GOAWAY such a stack completes the pipe's output once its own GOAWAY is out, unless the
    /// client has gone first; over ioxide's pipes that is a FIN after what was sent, over TLS behind a close_notify, and a
    /// wrapper passes Complete through to ioxide's writer for it.</item>
    /// </list>
    /// A TLS handshake stays where it is.
    ///
    /// Incremental mode has one thing more: a connection only moves to a reactor with a group id left
    /// (<see cref="IncrementalOptions.MaxConnections"/>).
    ///
    /// Off, a connection can't move, and hands its recv buffers back as it did before connections could. On, each
    /// buffer handed back is counted, so that a move knows when the connection holds none, and checked for one that
    /// comes back after the connection's life, whose next life can be on another reactor.
    ///
    /// What it can't see: a reactor goes by its own thread, so one whose CPU is shared, and that waits in a queue for it
    /// after a completion has come, reads less busy than it is. A connection is weighed by the time its recv completions
    /// take, so what its handler does after awaiting something else isn't in its weight. One whose handler is at work for
    /// more than 2 s in one go stays.
    /// </remarks>
    public bool Rebalance { get; init; } = false;

    /// <summary>
    /// How often, with <see cref="Rebalance"/>, the reactors look at their loads together, in milliseconds: in whole ticks of
    /// ~250 ms, three at the least. A minute by default, for a server whose load takes far longer than that to go uneven.
    /// Each look reads the two ticks before it; between looks a reactor pays nothing for any of this. A look that pairs
    /// reactors has the next follow it three ticks later, until the loads are even. A benchmark that changes the load every
    /// few seconds wants a short interval: with 750 ms a reactor's load is spread over the others in two seconds or so.
    /// </summary>
    public int RebalanceIntervalMs { get; init; } = 60_000;
}
