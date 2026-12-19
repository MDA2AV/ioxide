using System.Runtime.CompilerServices;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// Which reactor serves a new connection (<see cref="TcpOptions.AcceptBalance"/>). The kernel hands each one to a
/// reactor's listener by a hash of its addresses, however busy that reactor is. A busy one hands the socket on before the
/// connection has anything that ties it to a reactor: no buffer, no recv, no handler. Here is what the reactor does for
/// it: it measures itself at each tick, asks its <see cref="AcceptBalancer"/> at each accept, and posts the socket to the
/// reactor drawn. Which one, and when, is the balancer's; what each reactor publishes for the others is its
/// <see cref="LoadCard"/>.
/// </summary>
public sealed unsafe partial class Reactor
{
    // The cards of the reactors sharing one ServerConfig, by ShardIndex.
    private static readonly ConditionalWeakTable<ServerConfig, LoadCard?[]> AcceptFleets = new();

    // Null with the option off, and for a reactor alone or numbered out of its fleet, which is all an accept and a
    // connection's start look at then.
    private AcceptBalancer? _balancer;
    private LoadCard? _loadCard;

    private long _acceptsForwarded;

    /// <summary>
    /// Sockets this reactor accepted and handed to a less busy one (<see cref="TcpOptions.AcceptBalance"/>). One that finds the
    /// other stopping, or in incremental mode out of group ids, is closed there, and counts here all the same.
    /// </summary>
    public long AcceptsForwarded => Volatile.Read(ref _acceptsForwarded);

    // An accepted socket on its way to the reactor that is to serve it, and the port it came in on.
    private sealed record Accepted(Reactor Target, int Fd, ushort Port);

    // From the constructor, so the card is there for a Stop that comes before the loop to mark.
    private void InitAcceptBalance()
    {
        if (_tcp.AcceptBalance is not { } options || ShardCount <= 1 || (uint)_id >= (uint)ShardCount)
        {
            return;
        }

        _loadCard = new LoadCard(this, _incremental);
        LoadCard?[] fleet = AcceptFleets.GetValue(_config, static config => new LoadCard?[config.ReactorCount]);
        _balancer = new AcceptBalancer(options, fleet, _loadCard, TickMs, (ulong)Random.Shared.NextInt64());
    }

    // Before the loop. A target from the start, not from its first tick: InitIncremental or InitSharedRingBuffer ran.
    private void JoinAcceptFleet()
    {
        if (_balancer is not { } balancer)
        {
            return;
        }

        balancer.Join(MeasureLoad());
        Volatile.Write(ref balancer.Fleet[_id], _loadCard);
        AddTicker(ReadLoad);
    }

    // On a fault and at the teardown, first. Its card says it stops, for a giver that read it from the fleet just before;
    // the slot is left to a reactor restarted in its place, if one has taken it.
    private void LeaveAcceptFleet()
    {
        if (_balancer is { } balancer)
        {
            _loadCard!.Stopping = true;
            Interlocked.CompareExchange(ref balancer.Fleet[_id], null, _loadCard);
        }
    }

    // Each tick.
    private void ReadLoad() => _balancer!.Tick(MeasureLoad(), NowMs);

    // Its thread's CPU time and the clock, its connections, its group ids, and the shared ring's head, which takes a
    // syscall (Linux 6.8+). Not where the kernel can't tell, nor in incremental mode, which has no shared ring.
    private LoadSample MeasureLoad()
    {
        long cpuNs = Native.ThreadCpuNs;
        long atMs = Native.MonotonicMs;
        int live = TcpLive;
        ushort head = 0;
        bool ringHeadKnown = _bufRing != null && _ringHeadReadable && TryReadRingHead(out head);
        return new LoadSample(cpuNs, atMs, live, _freeGids?.Count ?? 0, ringHeadKnown, _bufRingTail, head, _bufferRingEntries);
    }

    // While the balancer gives. False, and the socket stays. A stop there closes it, from the queue if need be
    // (DrainStoppedPosts).
    private bool ForwardAccept(int fd, ushort port)
    {
        if (_balancer!.Draw(NowMs) is not { } taker)
        {
            return false;
        }

        Volatile.Write(ref _acceptsForwarded, _acceptsForwarded + 1);
        Interlocked.Increment(ref taker.PendingHandoffs);
        Reactor target = taker.Owner!;
        target.ScheduleOnReactor(StartAccepted, new Accepted(target, fd, port));
        return true;
    }

    private static readonly Action<object?> StartAccepted = static state =>
    {
        var accepted = (Accepted)state!;
        accepted.Target.StartForwarded(accepted);
    };

    // One that comes once the stop has begun is closed, as an accept is from the stop on. One that fails to start faults
    // the reactor, as one it accepted itself does (DrainPostQ lets it through; StartConnection closed it).
    private void StartForwarded(Accepted accepted)
    {
        try
        {
            if (_stopRequested)
            {
                close(accepted.Fd);
                return;
            }
            StartConnection(accepted.Fd, accepted.Port);
        }
        finally
        {
            Interlocked.Decrement(ref _loadCard!.PendingHandoffs);
        }
    }
}
