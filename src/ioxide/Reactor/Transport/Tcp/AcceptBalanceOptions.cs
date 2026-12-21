namespace ioxide;

/// <summary>
/// How a busy reactor hands the sockets it accepts to less busy reactors of the same <see cref="ServerConfig"/>
/// (<see cref="TcpOptions.AcceptBalance"/>).
/// </summary>
/// <remarks>
/// Once a tick (~250 ms) every reactor reads how busy it was over the tick (<see cref="Reading"/>), and from the readings
/// of all of them works out their mean, the reactors that may take a socket from it, and whether it hands sockets on at
/// all until its next tick. It does when it has run <see cref="StartAfterMs"/>, reads <see cref="BusyFromPercent"/> or more and at
/// least the mean, the server has connections open (with none, there is nothing to price one by) and they live
/// <see cref="MinLifetimeMs"/> or longer, and some reactor reads <see cref="UnderMeanPercent"/> or more under the mean. Then, for each socket it accepts, it draws one of those, each in
/// proportion to how far under the mean it read, and hands the socket over if that one reads
/// <see cref="LighterByPercent"/> or more less than it and has room left (<see cref="FillPercent"/>, and on the shared
/// ring <see cref="MinFreeBuffersPercent"/>). Up to four draws; failing those it keeps the socket.
///
/// It places new connections only: one placed stays where it is, however busy it turns. By its CPU time alone
/// (<see cref="LoadReading.CpuTime"/>), a reactor whose handlers block, or that waits for a CPU other work takes, reads
/// less busy than it is; the default reading counts both. A reactor whose handlers hold its shared ring's buffers while
/// they wait asynchronously reads idle either way, as its loop waits too: <see cref="MinFreeBuffersPercent"/> keeps
/// sockets from that one.
/// </remarks>
public sealed record AcceptBalanceOptions
{
    /// <summary>
    /// How long a reactor runs before it hands anything on: a load generator's first burst of connections stays where the
    /// kernel's hash puts it, as do any that come while the readings are too few to go by.
    /// </summary>
    public int StartAfterMs { get; init; } = 10_000;

    /// <summary>How busy a reactor reads itself, in percent, under which it keeps every socket it accepts.</summary>
    public int BusyFromPercent { get; init; } = 50;

    /// <summary>
    /// The average lifetime under which the server's connections are too short to place by load: every reactor keeps every
    /// socket it accepts. Such connections come and go faster than the readings follow them, so a reactor that read light
    /// is already busier again by the time the sockets handed to it arrive, and the kernel's hash spreads them better. The
    /// lifetime is worked out from the connections that ended on all the reactors over the last second or so. 0 turns
    /// this test off.
    /// </summary>
    public int MinLifetimeMs { get; init; } = 4_000;

    /// <summary>How far under the mean, in points, a reactor has to read to take sockets from busier ones.</summary>
    public int UnderMeanPercent { get; init; } = 5;

    /// <summary>How much less, in points, the reactor drawn has to read than the one handing it a socket.</summary>
    public int LighterByPercent { get; init; } = 10;

    /// <summary>
    /// How much of its room to the mean a reactor fills before its next reading, in percent. What it took since its last
    /// reading, sockets still on their way to it included, is counted at the cost the server's connections have on
    /// average; past this share it is passed over. Every busy reactor reads the same loads, and without it they would all
    /// fill the same one until its next reading. That average is the readings over all open connections, idle ones too:
    /// many idle ones beside a few busy ones, or load from other work (QUIC, UDP, work posted to a reactor), price a
    /// connection low, and a light reactor can then take a whole burst of busy ones before its next reading.
    /// </summary>
    public int FillPercent { get; init; } = 50;

    /// <summary>
    /// On the shared ring, the share of its buffers, in percent, a reactor keeps free: it takes sockets only while more
    /// than this share of the ring is free, and before its next reading no more sockets than it has free buffers above
    /// that share. Handlers that hold the ring's buffers, awaiting something before they read what came, make a reactor
    /// read idle, while the sockets handed to it would wait for a buffer. In incremental mode its group ids limit it
    /// instead (<see cref="IncrementalOptions.MaxConnections"/>). Before Linux 6.8 the kernel doesn't tell how full the
    /// ring is, and this isn't checked.
    /// </summary>
    public int MinFreeBuffersPercent { get; init; } = 25;

    /// <summary>
    /// How a reactor reads how busy it is: by default <see cref="LoadReading.BusyTime"/>, which counts a handler that
    /// blocks and a reactor waiting for a CPU, for two clock reads around each wait of its loop; or
    /// <see cref="LoadReading.CpuTime"/>, its thread's CPU time alone, which adds nothing to its loop.
    /// </summary>
    public LoadReading Reading { get; init; } = LoadReading.BusyTime;
}

/// <summary>How a reactor balancing accepts reads how busy it is (<see cref="AcceptBalanceOptions.Reading"/>).</summary>
public enum LoadReading
{
    /// <summary>
    /// The default: the share of the tick it was on a CPU or waiting for one, or out of its loop's wait for completions,
    /// whichever is more: a handler that blocks and a CPU taken by other work count as busy. Two clock reads around each
    /// wait of its loop (~30 ns), and two syscalls a tick (its CPU time, and its wait for a CPU from
    /// /proc/thread-self/schedstat). Neither part alone would do: with DEFER_TASKRUN the kernel does much of a reactor's
    /// I/O inside the wait, which time out of the wait misses.
    /// </summary>
    BusyTime,

    /// <summary>
    /// The share of the tick its thread was on a CPU: one syscall a tick, nothing in its loop. A reactor whose handlers
    /// block, or that waits for a CPU other work takes, reads less busy than it is, and is handed more.
    /// </summary>
    CpuTime,
}
