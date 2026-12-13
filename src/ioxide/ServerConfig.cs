namespace ioxide;

/// <summary>
/// All server tunables; override via object initializer. Engine-wide knobs live here; everything
/// transport-specific is grouped: <see cref="Tcp"/> (listeners, connection pool, write path),
/// <see cref="Udp"/> (raw datagram sockets), <see cref="Quic"/> (the QUIC transport, which binds
/// its own UDP port).
/// </summary>
public sealed record ServerConfig
{
    /// <summary>
    /// How many reactors the server runs, each a thread with a ring and receive buffers of its own: by default
    /// <see cref="RecvSlots"/> x <see cref="RecvBufferSize"/>, 128 MiB, which even a few connections come to touch.
    /// Defaults to one; set it for more, to <see cref="Environment.ProcessorCount"/> for one per CPU the process may use.
    /// </summary>
    public int ReactorCount { get; init; } = 1;

    // io_uring SQ/CQ depth.
    public uint RingEntries { get; init; } = 8192;

    /// <summary>
    /// How long, in milliseconds, a reactor goes on through the completions of one pass before it hands the kernel the
    /// sends those completions queued, and runs the rebalancer's tick if one is due (<see cref="TcpOptions.Rebalance"/>).
    /// 5 by default; 0 turns it off.
    ///
    /// A pass runs every completion the ring has ready before its next wait, and the sends they queue reach the kernel
    /// only at that wait, the tickers run only after it: with quick handlers, microseconds later. A handler that holds its
    /// reactor (CPU work done inline, a call that blocks) stretches the pass, and a response queued before it waits for
    /// the rest of the pass, done or not. With a slice it waits about the slice and the handler running when it ran out:
    /// a handler is never stopped part way, so a 5 ms one still holds what came before it for 5 ms. Every other ticker
    /// (the timeout sweeps, <see cref="Reactor.AddTicker"/>'s) still runs only between passes, after every completion
    /// reaped with it is dispatched, and as often as without a slice: the rebalancer's tick has a turn of its own.
    ///
    /// A thread of ioxide's own, while a reactor with a slice runs, flags a pass past its slice: it wakes every
    /// millisecond, reads the clock (CLOCK_MONOTONIC_COARSE, so the slice is as fine as the kernel's tick) and looks at
    /// each reactor. The reactor pays a load of the flag after each completion of a pass but its last. What is posted to
    /// the reactor runs outside the slice, between passes.
    /// </summary>
    public int PassSliceMs { get; init; } = 5;

    /// <summary>
    /// Slots each reactor's table of in-flight ring operations starts with: every timer, and every
    /// socket or file operation of the pg, redis, HTTP and file clients, holds one until it
    /// completes. The table doubles when it runs out, so this only sets where that first happens.
    /// </summary>
    public int OpSlots { get; init; } = 4096;

    /// <summary>
    /// Whether an IPv6 socket takes IPv4 clients too, as IPv4-mapped peers (IPV6_V6ONLY=0), so one socket serves both
    /// families. With no address, true binds :: and false (default) binds 0.0.0.0, IPv4 only. A socket given an IPv6
    /// address (<see cref="TcpOptions.Address"/>, <see cref="UdpOptions.Address"/>, <see cref="QuicOptions.Address"/>)
    /// is IPv6 only when false, so :: refuses IPv4. One given an IPv4 or an IPv4-mapped address (::ffff:a.b.c.d) is IPv4
    /// only either way. Applies to TCP listeners, UDP sockets and the QUIC socket alike.
    /// </summary>
    public bool DualStack { get; init; } = false;

    // --- reactor recv machinery: io_uring provided-buffer rings, registered per reactor at
    //     startup (TCP recv draws on them; UDP has its own ring, sized by UdpOptions.RecvSlots). ---

    // Shared buffer ring - the default recv mode, used when Incremental is null.
    public int RecvBufferSize { get; init; } = 32 * 1024;
    public int RecvSlots      { get; init; } = 4096;

    /// <summary>
    /// Per-connection buffer rings (IOU_PBUF_RING_INC, kernel 6.12+): setting this IS enabling
    /// the mode - the shared-ring knobs above go unused. Null (default) = shared ring.
    /// </summary>
    public IncrementalOptions? Incremental { get; init; }

    /// <summary>
    /// The TCP transport: listeners, connection pool, and the write path. Null (default) opens no
    /// TCP listener, the way an unset <see cref="Quic"/> opens no QUIC port, so a server binds TCP
    /// only when it asks to: <c>new()</c> listens on <see cref="TcpOptions.Port"/>.
    /// </summary>
    public TcpOptions? Tcp { get; init; }

    /// <summary>
    /// Raw UDP sockets (datagrams reach <see cref="Reactor.OnDatagram"/>). Null opens none, which
    /// is what a TCP-only server wants. QUIC binds its own port either way and falls back to the
    /// default <see cref="UdpOptions.RecvSlots"/> / <see cref="UdpOptions.Gro"/> when this is null -
    /// the same values it would get from an unset <see cref="UdpOptions"/>.
    /// </summary>
    public UdpOptions? Udp { get; init; } = new();

    /// <summary>
    /// Enable the QUIC transport (Reactor.Quic.cs). Its port is bound as a UDP socket
    /// automatically (no need to repeat it in <see cref="UdpOptions.Ports"/>); datagrams on that
    /// port are demultiplexed by connection ID instead of reaching <see cref="Reactor.OnDatagram"/>.
    /// </summary>
    public QuicOptions? Quic { get; init; }
}

/// <summary>
/// The incremental recv mode (kernel 6.12+): one small provided-buffer ring per connection, the
/// kernel appending successive recvs into the same buffer until it fills. Reserved native memory
/// ≈ MaxConnections × RecvSlots × RecvBufferSize × ReactorCount.
/// </summary>
public sealed record IncrementalOptions
{
    /// <summary>
    /// One buffer-group id per active connection; accepts past this are shed, and no connection is moved to a reactor at it
    /// (<see cref="TcpOptions.Rebalance"/>).
    /// </summary>
    public int MaxConnections { get; init; } = 4096;

    /// <summary>
    /// Buffers per connection ring, and entries of the connection's receive queue, which holds a delivery per buffer at most:
    /// once its handler holds them all the recv waits for a buffer. <see cref="TcpOptions.RecvQueueEntries"/> is the shared
    /// ring's.
    /// </summary>
    public int RecvSlots { get; init; } = 16;

    /// <summary>Bytes per buffer - the kernel appends into it across recvs.</summary>
    public int RecvBufferSize { get; init; } = 4096;
}
