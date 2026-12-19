using System.Runtime.CompilerServices;

namespace ioxide;

/// <summary>
/// Which reactor a busy one hands a socket it accepts to (<see cref="TcpOptions.AcceptBalance"/>): the rules, and nothing
/// else. At each tick it turns what its reactor measured into the reading that reactor publishes on its card, and plans
/// from the cards of all; at each accept it draws a reactor, or none. It reads no clock and makes no syscall: its reactor
/// measures, posts, and hands it the time. One per reactor, on that reactor's thread but for the cards, which the others
/// read.
/// </summary>
internal sealed class AcceptBalancer
{
    /// <summary>How many reactors a socket is offered to before the one that accepted it keeps it.</summary>
    private const int TakerDraws = 4;

    private readonly AcceptBalanceOptions _options;

    // The cards of the reactors sharing one ServerConfig, by ShardIndex, and this reactor's.
    private readonly LoadCard?[] _fleet;
    private readonly LoadCard _card;

    // The reactor's tick, which its readings come at; a reading older than two is a reactor stuck in something, which is
    // handed nothing.
    private readonly int _tickMs;
    private readonly long _staleAfterMs;

    // Its own: the thread's CPU time at the last reading, and when it starts handing sockets on (StartAfterMs).
    private long _cpuNsAtLastTick;
    private long _balanceFromMs;

    // Its plan until the next tick: whether it hands sockets on, the mean of the readings, what a connection costs on
    // average (points of a CPU), the most a reactor may read to take one (LighterByPercent under this one's), and the
    // reactors that may, with their running weights.
    private bool _giving;
    private int _fleetMean;
    private double _costPerConnection;
    private int _takerLoadAtMost;
    private readonly int[] _takers;
    private readonly int[] _takerWeights;
    private int _takerCount;

    // The draws' xorshift64 state: they run on the reactor's thread alone.
    private ulong _random;

    internal AcceptBalancer(AcceptBalanceOptions options, LoadCard?[] fleet, LoadCard card, int tickMs, ulong seed)
    {
        _options = options;
        _fleet = fleet;
        _card = card;
        _tickMs = tickMs;
        _staleAfterMs = 2L * tickMs;
        _takers = new int[fleet.Length];
        _takerWeights = new int[fleet.Length];
        // splitmix64's finalizer: seeds next to each other start unrelated, and only 0 gives 0, which xorshift never
        // leaves, so it takes another.
        ulong mixed = (seed ^ (seed >> 30)) * 0xBF58476D1CE4E5B9UL;
        mixed = (mixed ^ (mixed >> 27)) * 0x94D049BB133111EBUL;
        mixed ^= mixed >> 31;
        _random = mixed != 0 ? mixed : 0x9E3779B97F4A7C15UL;
    }

    internal LoadCard?[] Fleet => _fleet;

    internal LoadCard Card => _card;

    /// <summary>Whether it hands sockets on until the next tick.</summary>
    internal bool Giving => _giving;

    /// <summary>The reading it starts from, before its reactor's loop: it is a target from the start, not from its first tick.</summary>
    internal void Join(in LoadSample sample)
    {
        _cpuNsAtLastTick = sample.CpuNs;
        _card.LastTickMs = sample.AtMs;
        _card.FreeGroupIdsAtLastTick = sample.FreeGroupIds;
        _card.SpareBuffersAtLastTick = SpareBuffers(sample);
        _balanceFromMs = sample.AtMs + _options.StartAfterMs;
    }

    /// <summary>
    /// Each tick: its reading, then its plan until the next one. <paramref name="nowMs"/> is its reactor's loop clock,
    /// which the others' readings are judged by.
    /// </summary>
    internal void Tick(in LoadSample sample, long nowMs)
    {
        LoadCard card = _card;
        int started = card.StartedTotal;
        int ended = Math.Max(0, started - card.StartedTotalAtLastTick - (sample.Connections - card.ConnectionsAtLastTick));   // started, less the growth in connections
        Volatile.Write(ref card.AvgEndedPerTickX256, (3 * card.AvgEndedPerTickX256 + ended * 256) / 4);
        if (card.Incremental)
        {
            Volatile.Write(ref card.FreeGroupIdsAtLastTick, sample.FreeGroupIds);
        }
        Volatile.Write(ref card.SpareBuffersAtLastTick, SpareBuffers(sample));
        // After the room above: a draw reads this before it, so one that sees this reading's count sees its room too.
        Volatile.Write(ref card.StartedTotalAtLastTick, started);
        Volatile.Write(ref card.CpuPercent, (int)((sample.CpuNs - _cpuNsAtLastTick) / (10_000 * Math.Max(1, sample.AtMs - card.LastTickMs))));
        Volatile.Write(ref card.ConnectionsAtLastTick, sample.Connections);
        Volatile.Write(ref card.LastTickMs, sample.AtMs);
        _cpuNsAtLastTick = sample.CpuNs;
        Plan(sample.AtMs, nowMs);
    }

    // The shared ring's free buffers past MinFreeBuffersPercent of them, where the kernel told its head. No limit without a
    // shared ring, as in incremental mode, which its group ids limit, nor where the kernel can't tell.
    private int SpareBuffers(in LoadSample sample)
        => sample.RingHeadKnown ? SpareBuffers(sample.RingTail, sample.RingHead, sample.RingEntries, _options.MinFreeBuffersPercent) : int.MaxValue;

    /// <summary>What a ring holds from the kernel's head to its tail, both ushorts that wrap, past minFreePercent of its entries.</summary>
    internal static int SpareBuffers(ushort tail, ushort head, uint entries, int minFreePercent)
        => (ushort)(tail - head) - (int)(entries * minFreePercent / 100);

    /// <summary>
    /// From the readings of all: their mean, what a connection costs on average, how long one lives, who may take a socket
    /// (those far enough under the mean, weighted by how far), and whether this one hands sockets on at all
    /// (<see cref="AcceptBalanceOptions"/>). A reactor that can't take a socket now (stopping, stuck in something, out of
    /// group ids in incremental mode, or short of free buffers on the shared ring) counts for none of it. Each card is
    /// read once. <paramref name="atMs"/> is the time of its own reading, which StartAfterMs runs from;
    /// <paramref name="nowMs"/> its reactor's loop clock.
    /// </summary>
    internal void Plan(long atMs, long nowMs)
    {
        AcceptBalanceOptions options = _options;
        LoadCard?[] fleet = _fleet;
        LoadCard own = _card;
        int[] takers = _takers, weights = _takerWeights;
        int ownLoad = own.CpuPercent, sum = 0, members = 0, candidates = 0;
        long live = 0, ended = 0;
        for (int i = 0; i < fleet.Length; i++)
        {
            LoadCard? card = fleet[i];
            int load;
            if (card == own)
            {
                load = ownLoad;
            }
            else if (card is null || (load = LoadAsTarget(card, nowMs)) == int.MaxValue)
            {
                continue;
            }
            else
            {
                takers[candidates] = i;   // weighed below, once the mean is known
                weights[candidates++] = load;
            }
            sum += load;
            live += Volatile.Read(ref card.ConnectionsAtLastTick);
            ended += Volatile.Read(ref card.AvgEndedPerTickX256);
            members++;
        }

        int mean = sum / Math.Max(1, members), count = 0, weight = 0;
        for (int j = 0; j < candidates; j++)
        {
            int under = mean - weights[j];
            if (under > 0 && under >= options.UnderMeanPercent)
            {
                weight += under;
                takers[count] = takers[j];
                weights[count++] = weight;
            }
        }

        _fleetMean = mean;
        _costPerConnection = live > 0 ? (double)sum / live : 0;
        _takerLoadAtMost = ownLoad - options.LighterByPercent;
        _takerCount = count;
        _giving = count > 0 && atMs >= _balanceFromMs && ownLoad >= options.BusyFromPercent && ownLoad >= mean
            // the server's connections' average lifetime, live / ended per ms over all its reactors (a socket handed on ends
            // on the one it went to), at least MinLifetimeMs
            && ended * options.MinLifetimeMs <= live * 256 * _tickMs;
    }

    /// <summary>
    /// A reactor drawn in proportion to how far under the mean it read, if it reads enough less than this one and has room:
    /// what it took since its last reading (started there, or on its way), at the average cost of a connection, short of
    /// FillPercent of its way to the mean, in incremental mode fewer than the group ids it had left, and on the shared ring
    /// fewer than its free buffers past MinFreeBuffersPercent. What it took, not what it gained: connections that ended
    /// since make no room before its next reading, or a wave of them reconnecting together would pile onto whoever read
    /// lightest. One that took nothing yet has room. Null after <see cref="TakerDraws"/> draws, and the socket stays.
    /// <paramref name="nowMs"/> is the reactor's loop clock.
    /// </summary>
    internal LoadCard? Draw(long nowMs)
    {
        int count = _takerCount;
        if (count == 0)
        {
            return null;
        }

        LoadCard?[] fleet = _fleet;
        int[] takers = _takers, weights = _takerWeights;
        int total = weights[count - 1], fill = _options.FillPercent;
        for (int draw = 0; draw < TakerDraws; draw++)
        {
            int x = NextBelow(total), k = 0;
            while (weights[k] <= x)
            {
                k++;
            }

            // Each field of its card read once. One that has left, stops, is stuck, or reads too busy is passed over.
            LoadCard? taker = fleet[takers[k]];
            if (taker is null || taker.Stopping || nowMs - Volatile.Read(ref taker.LastTickMs) > _staleAfterMs)
            {
                continue;
            }
            int cpuPercent = Volatile.Read(ref taker.CpuPercent);
            if (cpuPercent > _takerLoadAtMost)
            {
                continue;
            }

            double room = (_fleetMean - cpuPercent) * fill / 100.0;
            // In this order took never reads negative nor misses a socket starting meanwhile, and the room is that
            // reading's. Never negative, it passes over one that had no group id or buffer to spare.
            int startedAtLastTick = Volatile.Read(ref taker.StartedTotalAtLastTick);
            int pending = Volatile.Read(ref taker.PendingHandoffs);
            int started = Volatile.Read(ref taker.StartedTotal);
            int freeGroupIds = Volatile.Read(ref taker.FreeGroupIdsAtLastTick);
            int spareBuffers = Volatile.Read(ref taker.SpareBuffersAtLastTick);
            int took = started - startedAtLastTick + pending;
            if ((taker.Incremental && took >= freeGroupIds) || took >= spareBuffers)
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
    private int LoadAsTarget(LoadCard card, long nowMs)
        => card.Stopping || nowMs - Volatile.Read(ref card.LastTickMs) > _staleAfterMs
            || (card.Incremental && Volatile.Read(ref card.FreeGroupIdsAtLastTick) <= 0)
            || Volatile.Read(ref card.SpareBuffersAtLastTick) <= 0
            ? int.MaxValue
            : Volatile.Read(ref card.CpuPercent);

    // Below total, which is positive, from the high half of an xorshift64 step scaled down. Inlined into the draw even
    // without a profile, which the JIT does not do by itself.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int NextBelow(int total)
    {
        ulong x = _random;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        _random = x;
        return (int)(((x >> 32) * (ulong)total) >> 32);
    }
}

/// <summary>
/// What a reactor measured of itself, raw, for its <see cref="AcceptBalancer"/>: its thread's CPU time, when, its
/// connections, in incremental mode the group ids it has left, and on the shared ring its tail, the kernel's head, if the
/// kernel told it (Linux 6.8+), and its size.
/// </summary>
internal readonly record struct LoadSample(
    long CpuNs, long AtMs, int Connections, int FreeGroupIds, bool RingHeadKnown, ushort RingTail, ushort RingHead, uint RingEntries);
