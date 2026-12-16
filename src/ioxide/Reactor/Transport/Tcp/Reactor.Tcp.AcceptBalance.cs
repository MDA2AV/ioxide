using System.Runtime.CompilerServices;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// Which reactor serves a new connection (<see cref="TcpOptions.AcceptBalance"/>). The kernel hands each one to a
/// reactor's listener by a hash of its addresses, however busy that reactor is. A busy one hands the socket on before the
/// connection has anything that ties it to a reactor: no buffer, no recv, no handler.
/// </summary>
public sealed unsafe partial class Reactor
{
    /// <summary>A reading older than this is a reactor stuck in something, which is handed nothing.</summary>
    private const int ReadingStaleMs = 2 * TickMs;

    /// <summary>How many reactors a socket is offered to before the one that accepted it keeps it.</summary>
    private const int TakerDraws = 4;

    // The reactors sharing one ServerConfig, by ShardIndex. Empty with the option off, which is all an accept looks at then.
    private static readonly ConditionalWeakTable<ServerConfig, Reactor?[]> AcceptFleets = new();
    private Reactor?[] _acceptFleet = [];

    // What the others read of it, written at each tick: the share of the tick its thread was on a CPU, when, the
    // connections it had then, those that ended per tick (smoothed over about a second, x256), in incremental mode the
    // group ids it had left, and on the shared ring its free buffers past MinFreeBuffersPercent (int.MaxValue, no limit,
    // in incremental mode or where the kernel can't tell).
    private int _cpuPercent;
    private long _cpuReadAtMs;
    private int _liveAtRead;
    private int _endedPerTick256;
    private int _gidsLeftAtRead;
    private int _spareBuffersAtRead;

    // What it took since: the connections it ever started (its own and handed ones), the count at its last reading, and
    // the sockets handed to it that it has not started yet.
    private int _started;
    private int _startedAtRead;
    private int _inbound;

    // Its own: the thread's CPU time at the last tick.
    private long _cpuNsAtRead;

    // Its plan until the next tick: whether it hands sockets on, the mean of the readings, what a connection costs on
    // average (points of a CPU), and the reactors that may take one, with their running weights.
    private long _balanceFromMs;
    private bool _giving;
    private int _fleetMean;
    private double _costPerConnection;
    private int[] _takers = [];
    private int[] _takerWeights = [];
    private int _takerCount;

    private long _acceptsForwarded;

    /// <summary>
    /// Sockets this reactor accepted and handed to a less busy one (<see cref="TcpOptions.AcceptBalance"/>). One that finds the
    /// other stopping, or in incremental mode out of group ids, is closed there, and counts here all the same.
    /// </summary>
    public long AcceptsForwarded => Volatile.Read(ref _acceptsForwarded);

    // An accepted socket on its way to the reactor that is to serve it, and the port it came in on.
    private sealed record Accepted(Reactor Target, int Fd, ushort Port);

    // Before the loop.
    private void JoinAcceptFleet()
    {
        if (_tcp.AcceptBalance is not { } options || ShardCount <= 1 || (uint)_id >= (uint)ShardCount)
        {
            return;
        }

        _cpuNsAtRead = Native.ThreadCpuNs;
        _cpuReadAtMs = Native.MonotonicMs;
        // A target from the start, not from its first tick: InitIncremental or InitSharedRingBuffer ran.
        _gidsLeftAtRead = _freeGids?.Count ?? 0;
        _spareBuffersAtRead = SpareBuffers(options);
        _balanceFromMs = _cpuReadAtMs + options.StartAfterMs;
        _takers = new int[ShardCount];
        _takerWeights = new int[ShardCount];
        _acceptFleet = AcceptFleets.GetValue(_config, static config => new Reactor?[config.ReactorCount]);
        Volatile.Write(ref _acceptFleet[_id], this);
        AddTicker(ReadLoad);
    }

    // At its teardown, unless a reactor restarted in its place has taken its slot.
    private void LeaveAcceptFleet()
    {
        if (_acceptFleet.Length > 0)
        {
            Interlocked.CompareExchange(ref _acceptFleet[_id], null, this);
        }
    }

    // Each tick: its reading, then its plan until the next one.
    private void ReadLoad()
    {
        long cpuNs = Native.ThreadCpuNs;
        long nowMs = Native.MonotonicMs;
        int live = TcpLive;
        int ended = Math.Max(0, _started - _startedAtRead - (live - _liveAtRead));   // started, less the growth in live ones
        Volatile.Write(ref _endedPerTick256, (3 * _endedPerTick256 + ended * 256) / 4);
        if (_incremental)
        {
            Volatile.Write(ref _gidsLeftAtRead, _freeGids!.Count);
        }
        Volatile.Write(ref _spareBuffersAtRead, SpareBuffers(_tcp.AcceptBalance!));
        // After the room above: a draw reads this before it, so one that sees this reading's count sees its room too.
        Volatile.Write(ref _startedAtRead, _started);
        Volatile.Write(ref _cpuPercent, (int)((cpuNs - _cpuNsAtRead) / (10_000 * Math.Max(1, nowMs - _cpuReadAtMs))));
        Volatile.Write(ref _liveAtRead, live);
        Volatile.Write(ref _cpuReadAtMs, nowMs);
        _cpuNsAtRead = cpuNs;
        PlanForwards(nowMs);
    }

    // The shared ring's free buffers past MinFreeBuffersPercent of them, by the kernel's head, which takes a syscall
    // (Linux 6.8+). No limit without a shared ring, as in incremental mode, which its group ids limit, nor where the
    // kernel can't tell.
    private int SpareBuffers(AcceptBalanceOptions options)
    {
        if (_bufRing == null || !_ringHeadReadable || !TryReadRingHead(out ushort head))
        {
            return int.MaxValue;
        }
        return SpareBuffers(_bufRingTail, head, _bufferRingEntries, options.MinFreeBuffersPercent);
    }

    // What a ring holds from the kernel's head to its tail, both ushorts that wrap, past minFreePercent of its entries.
    private static int SpareBuffers(ushort tail, ushort head, uint entries, int minFreePercent)
        => (ushort)(tail - head) - (int)(entries * minFreePercent / 100);

    // From the readings of all: their mean, what a connection costs on average, how long one lives, who may take a socket
    // (those far enough under the mean, weighted by how far), and whether this one hands sockets on at all
    // (AcceptBalanceOptions). A reactor that can't take a socket now (stopping, stuck in something, out of group ids in
    // incremental mode, or short of free buffers on the shared ring) counts for none of it.
    private void PlanForwards(long nowMs)
    {
        AcceptBalanceOptions options = _tcp.AcceptBalance!;
        Reactor?[] fleet = _acceptFleet;
        int sum = 0, members = 0;
        long live = 0, ended = 0;
        foreach (Reactor? reactor in fleet)
        {
            if (reactor is not null && (reactor == this || LoadAsTarget(reactor) != int.MaxValue))
            {
                sum += Volatile.Read(ref reactor._cpuPercent);
                live += Volatile.Read(ref reactor._liveAtRead);
                ended += Volatile.Read(ref reactor._endedPerTick256);
                members++;
            }
        }

        int mean = sum / Math.Max(1, members), count = 0, weight = 0;
        for (int i = 0; i < fleet.Length; i++)
        {
            int load = fleet[i] == this ? int.MaxValue : LoadAsTarget(fleet[i]);
            int under = load == int.MaxValue ? 0 : mean - load;
            if (under > 0 && under >= options.UnderMeanPercent)
            {
                weight += under;
                _takers[count] = i;
                _takerWeights[count++] = weight;
            }
        }

        _fleetMean = mean;
        _costPerConnection = live > 0 ? (double)sum / live : 0;
        _takerCount = count;
        int own = _cpuPercent;
        _giving = count > 0 && nowMs >= _balanceFromMs && own >= options.BusyFromPercent && own >= mean
            // the server's connections' average lifetime, live / ended per ms over all its reactors (a socket handed on ends
            // on the one it went to), at least MinLifetimeMs
            && ended * options.MinLifetimeMs <= live * 256 * TickMs;
    }

    // False, and the socket stays. A stop there closes it, from the queue if need be (DrainStoppedPosts).
    private bool ForwardAccept(int fd, ushort port)
    {
        if (!_giving || DrawTaker() is not { } target)
        {
            return false;
        }

        Volatile.Write(ref _acceptsForwarded, _acceptsForwarded + 1);
        Interlocked.Increment(ref target._inbound);
        target.ScheduleOnReactor(StartAccepted, new Accepted(target, fd, port));
        return true;
    }

    // A reactor drawn in proportion to how far under the mean it read, if it reads enough less than this one and has room:
    // what it took since its last reading (started there, or on its way), at the average cost of a connection, short of
    // FillPercent of its way to the mean, in incremental mode fewer than the group ids it had left, and on the shared ring
    // fewer than its free buffers past MinFreeBuffersPercent. What it took, not what it gained: connections that ended
    // since make no room before its next reading, or a wave of them reconnecting together would pile onto whoever read
    // lightest. One that took nothing yet has room.
    private Reactor? DrawTaker()
    {
        if (_takerCount == 0)
        {
            return null;
        }

        AcceptBalanceOptions options = _tcp.AcceptBalance!;
        int own = _cpuPercent, total = _takerWeights[_takerCount - 1];
        for (int draw = 0; draw < TakerDraws; draw++)
        {
            int x = Random.Shared.Next(total), k = 0;
            while (_takerWeights[k] <= x)
            {
                k++;
            }

            Reactor? taker = _acceptFleet[_takers[k]];
            int reading = LoadAsTarget(taker);
            if (reading > own - options.LighterByPercent)
            {
                continue;
            }

            double room = (_fleetMean - reading) * options.FillPercent / 100.0;
            // In this order took never reads negative nor misses a socket starting meanwhile, and the room is that reading's.
            int startedAtRead = Volatile.Read(ref taker!._startedAtRead);
            int inbound = Volatile.Read(ref taker._inbound);
            int started = Volatile.Read(ref taker._started);
            int gidsLeft = Volatile.Read(ref taker._gidsLeftAtRead);
            int spare = Volatile.Read(ref taker._spareBuffersAtRead);
            int took = started - startedAtRead + inbound;
            if ((taker._incremental && took >= gidsLeft) || took >= spare)
            {
                continue;
            }
            if (room > 0 && (took <= 0 || took * _costPerConnection < room))
            {
                return taker;
            }
        }
        return null;
    }

    // Its last reading; none for a reactor that is stopping, stuck in something (its tick overdue), or then out of group ids
    // or short of free buffers.
    private int LoadAsTarget(Reactor? reactor)
        => reactor is null || reactor._stopRequested || NowMs - Volatile.Read(ref reactor._cpuReadAtMs) > ReadingStaleMs
            || (reactor._incremental && Volatile.Read(ref reactor._gidsLeftAtRead) <= 0)
            || Volatile.Read(ref reactor._spareBuffersAtRead) <= 0
            ? int.MaxValue
            : Volatile.Read(ref reactor._cpuPercent);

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
            Interlocked.Decrement(ref _inbound);
        }
    }
}
