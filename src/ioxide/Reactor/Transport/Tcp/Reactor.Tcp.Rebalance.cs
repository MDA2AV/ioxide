using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// Which connections move, and where (<see cref="TcpOptions.Rebalance"/>). The kernel spreads connections over the
/// reactors as they connect, knowing nothing of what each will ask for, so some reactors can end up with all the busy ones.
/// </summary>
/// <remarks>
/// The reactors of one <see cref="ServerConfig"/> look at their loads together, every
/// <see cref="TcpOptions.RebalanceIntervalMs"/>, at the same moments by the clock. Over each of the two ticks before a look
/// each one reads how busy it is: the share of the tick its thread spent on a CPU, or kept from waiting for completions if
/// that is more. One that may give at the look weighs its connections over the second tick, by the time their recv
/// completions take. Once every reading is in, the first reactor to get to it takes the fleet's average, and pairs each
/// reactor <see cref="DeadbandPercent"/> points or more above it with ones below it, the idlest first, so the load evens
/// out at any level and in steps: a giver sheds a share of its distance from the average, its gain, and fills each taker
/// at most up to the average. Connections go at random, the heavier the likelier, dealt round-robin to the takers, so that
/// no taker gets a run of connections that send together. While a look pairs anyone the next comes three ticks later;
/// otherwise at the interval.
/// </remarks>
public sealed unsafe partial class Reactor
{
    /// <summary>
    /// How far above the fleet's average load, in points, a reactor gives connections away, to ones below the average.
    /// </summary>
    private const int DeadbandPercent = 10;

    /// <summary>
    /// From this reading on a reactor is saturated: its reading can't say how far behind it is, so its load is taken to be
    /// the reading over the share of its connections it got through in the tick.
    /// </summary>
    private const int SaturatedPercent = 95;

    /// <summary>The most takers one giver deals connections to in a round.</summary>
    private const int MaxTakers = 8;

    /// <summary>A saturated giver gives over this many ticks, in each of which other connections come by.</summary>
    private const int SaturatedGivingTicks = 4;

    /// <summary>A connection that moved stays where it went this long, so the same ones don't go back and forth.</summary>
    private const int MoveCooldownMs = 4_000;

    // The share of its distance from the average a giver sheds: a give that overshot halves it, one that fell short grows it.
    private const double GainStart = 0.5, GainMin = 0.125, GainMax = 1;

    /// <summary>A taker whose last tick is older is stuck in something: nothing more is given to it.</summary>
    private const int LoadStaleMs = 2 * TickMs;

    /// <summary>
    /// From a look that pairs reactors to the next: the tick its givers give in, and two more, which the next look reads the
    /// loads over.
    /// </summary>
    private const int RoundTicks = 3;

    /// <summary>A look reads the two ticks before it; with the look's own, an interval is three ticks at the least.</summary>
    private const int ReadTicks = 2;

    // The reactors sharing one ServerConfig, by ShardIndex, as QuicFleets has them, and when they next look together.
    internal sealed class Fleet(int size)
    {
        public readonly Reactor?[] Members = new Reactor?[size];

        /// <summary>The tick, by the clock (NowMs / TickMs), whose reading the next look goes by. Its members read their loads over the tick before.</summary>
        public long NextLook = long.MaxValue;

        /// <summary>The last look whose pairs are made: by one reactor, the first to get to it.</summary>
        public long Paired = long.MinValue;

        /// <summary>Its members' mean load at the last look paired, in percent.</summary>
        public int Average;
    }

    // A look's pairing of one giver: its takers, and the weight that may still go to each.
    internal sealed class Assignment(long look)
    {
        public readonly long Look = look;
        public readonly Reactor[] Takers = new Reactor[MaxTakers];
        public readonly long[] Budget = new long[MaxTakers];
        public int Count;
    }

    private static readonly ConditionalWeakTable<ServerConfig, Fleet> Fleets = new();
    private Fleet? _fleetOf;
    private Reactor?[] _fleet = [];   // its members, for ReturnLate too
    private int _lookTicks;           // TcpOptions.RebalanceIntervalMs, in ticks

    // Its reading for a look: how busy it was over the last tick before it, and over the busier of the two. A saturated
    // one's is its load as its weights tell it, which can be over 100.
    private int _loadPercent;
    private int _loadPeak;
    private int _firstPercent = -1;           // of the first of the two, while it reads the second
    private long _loadLook = long.MinValue;   // which look
    private long _loadCpuNs;
    private long _loadTimestamp;
    private long _tickedAtMs;                 // when its ticker last ran, whatever it did

    // Over the ticks before a look its passes are timed, and over the second its receives weighed if it may give at the look.
    private bool _measuring;
    private bool _weighWindow;
    private long _worked;                     // outside the ring's wait, in Stopwatch ticks
    private long _passFrom;

    // Whether the loop times receives and charges them to their connections (DispatchWeighed): while weighing, and while giving.
    private bool _weighing;
    private long _weighLook;                  // the look the weights being taken are for
    private long _weight;                     // of its receives so far, for that look
    private double _weightSq;                 // the squares of its connections' weights so far, summed
    private int _weighedConns;                // how many of its connections came by
    private double _weightPerPoint;           // at the last look it weighed for: what a point of its load weighs
    private double _cycleWeightSq;            // and the squares of the weights of those that send, summed: as came by, or for a
                                              // saturated one with those still waiting
    private long _weighedFor = long.MinValue; // that look

    private Assignment? _assignment;          // a look's pairing, not taken up yet
    private Assignment? _giving;              // the one it gives by, for _givingTicks more ticks
    private int _givingTicks;
    private int _dealNext;                    // the taker the next connection to go is offered to first
    private double _pickPerWeight;            // of one that comes by, the chance per unit of its weight that it goes
    private bool _gave;
    private Reactor? _giver;                  // the one giving to this reactor
    private long _restUntil = long.MinValue;  // a giver that could give nothing isn't paired before this look
    private double _gain = GainStart;
    private bool _judgeGain;                  // its next reading says whether its last give overshot
    private Reactor[]? _pairing;              // scratch

    // Before the loop, once the reactor is all there to be given connections.
    private void JoinFleet()
    {
        if (!_tcp.Rebalance || ShardCount <= 1 || (uint)_id >= (uint)ShardCount)
        {
            return;
        }

        _lookTicks = Math.Max(ReadTicks + 1, _tcp.RebalanceIntervalMs / TickMs);
        _fleetOf = Fleets.GetValue(_config, static config => new Fleet(config.ReactorCount));
        _fleet = _fleetOf.Members;
        Volatile.Write(ref _fleet[_id], this);

        // The first look of a fleet: at the next whole interval by the clock, which every member finds the same.
        Interlocked.CompareExchange(ref _fleetOf.NextLook, NextRegularLook(Native.MonotonicMs / TickMs), long.MaxValue);
        AddTicker(BalanceTick);
    }

    // For good: the config can outlive its reactors, and have others after them. Moves under way end here, and what they
    // had reserved on other reactors goes back.
    private void LeaveFleet()
    {
        ReleaseTakers();

        // A pairing it hasn't taken up lets its takers go too, as its next tick would have, so their _giver no longer keeps
        // this reactor alive. A look on another thread that read this one as live before it stopped can still write a
        // pairing after this, whether it was stopped or faulted (a fault sets _stopRequested only in Teardown, which widens
        // that window); Pair sees that its giver left.
        if (Interlocked.Exchange(ref _assignment, null) is { } assignment)
        {
            LetGo(assignment);
        }
        foreach (TcpConnection? conn in _slots.AsSpan(0, _slotsUsed))
        {
            if (conn is not null)
            {
                EndMove(conn);
            }
        }
        if (_fleet.Length > 0)
        {
            Interlocked.CompareExchange(ref _fleet[_id], null, this);
        }
    }

    // The first whole interval by the clock far enough on to read the two ticks before it.
    private long NextRegularLook(long now) => (now + ReadTicks + 1 + _lookTicks - 1) / _lookTicks * _lookTicks;

    private void BalanceTick()
    {
        Fleet fleet = _fleetOf!;
        long now = NowMs / TickMs;
        Volatile.Write(ref _tickedAtMs, NowMs);
        if (_giving is not null && --_givingTicks == 0)
        {
            EndGiving(now);   // first: a giver that is done may weigh for the next look from this tick on
        }

        long look = Volatile.Read(ref fleet.NextLook);
        if (now >= look - ReadTicks && now < look && !_measuring)
        {
            BeginMeasuring(look);
        }
        else if (now == look - 1 && _measuring && _firstPercent < 0)
        {
            _firstPercent = Reading();   // the first of the two ticks
            StartReading();

            // It weighs over the second if it may give at the look: well above the average, or saturated, whose load only its
            // weights tell. Not while it gives, which looks at what comes by for that, nor while it rests.
            _weighWindow = !_stopRequested && _giving is null && _restUntil <= look
                && (_firstPercent >= SaturatedPercent || _firstPercent >= Volatile.Read(ref fleet.Average) + DeadbandPercent);
            _weight = 0;
            _weightSq = 0;
            _weighedConns = 0;
        }
        else if (now >= look && _measuring)
        {
            ReadLoad(look);
        }

        // Once everyone has read for it: the first one here pairs them all.
        long paired = Volatile.Read(ref fleet.Paired);
        if (now > look && paired < look && Interlocked.CompareExchange(ref fleet.Paired, look, paired) == paired)
        {
            Pair(fleet, look, now);
        }

        if (_giving is null && Interlocked.Exchange(ref _assignment, null) is { } assignment)
        {
            BeginGiving(assignment, now);
        }

        _weighing = (_measuring && _weighWindow) || _giving is not null;
    }

    private void BeginMeasuring(long look)
    {
        _measuring = true;
        _firstPercent = -1;
        _weighWindow = false;   // till the first tick says
        _weighLook = look;
        StartReading();
        _passFrom = _loadTimestamp;
    }

    private void StartReading()
    {
        _loadCpuNs = Native.ThreadCpuNs;
        _loadTimestamp = Stopwatch.GetTimestamp();
        _worked = 0;
    }

    // Since StartReading: the share on a CPU, or outside the ring's wait if more.
    private int Reading()
    {
        double wall = Stopwatch.GetElapsedTime(_loadTimestamp).TotalNanoseconds;
        double busy = Math.Max(Native.ThreadCpuNs - _loadCpuNs, _worked * (1e9 / Stopwatch.Frequency));
        return (int)Math.Min(100, 100 * busy / Math.Max(1, wall));
    }

    private void ReadLoad(long look)
    {
        int last = Reading();
        _measuring = false;
        if (_weighWindow)
        {
            _weightPerPoint = _weight / Math.Max(1.0, last);
            _cycleWeightSq = _weightSq;
            _weighedFor = look;

            // A saturated reactor's reading stops at 100 however far behind it is. Its load is told by the share of its
            // connections that came by in the tick, 500 for one that got through a fifth, and those still waiting are taken
            // to weigh as the ones that came by.
            if (last >= SaturatedPercent)
            {
                double coverage = Math.Clamp((double)_weighedConns / Math.Max(1, TcpLive), 0.05, 1);
                last = (int)(last / coverage);
                _cycleWeightSq /= coverage;
            }
        }

        // The first reading after a give: below the average it gave too much, still above it it could give more.
        if (_judgeGain && _giving is null)
        {
            _judgeGain = false;
            int average = Volatile.Read(ref _fleetOf!.Average);
            if (last < average - DeadbandPercent)
            {
                _gain = Math.Max(GainMin, _gain / 2);
            }
            else if (last >= average + DeadbandPercent)
            {
                _gain = Math.Min(GainMax, _gain * 1.5);
            }
        }
        Volatile.Write(ref _loadPercent, last);
        Volatile.Write(ref _loadPeak, Math.Max(last, _firstPercent));
        Volatile.Write(ref _loadLook, look);   // last: whoever sees it sees the reading
    }

    // By readings of the same ticks: givers by their last tick, the busiest first; takers by the busier of their two, so not
    // one quiet for a moment between bursts, the idlest first. A giver that weighed nothing for this look is left for the
    // next, which comes soon.
    private void Pair(Fleet fleet, long look, long now)
    {
        int size = fleet.Members.Length;
        Reactor[] scratch = _pairing ??= new Reactor[2 * size];
        long sum = 0;
        int read = 0;
        foreach (Reactor? reactor in fleet.Members)
        {
            if (ReadFor(reactor, look))
            {
                sum += reactor._loadPercent;
                read++;
            }
        }
        int average = (int)(sum / Math.Max(1, read));

        int giving = 0, taking = 0;
        foreach (Reactor? reactor in fleet.Members)
        {
            if (!ReadFor(reactor, look))
            {
                continue;
            }
            if (reactor._loadPercent >= average + DeadbandPercent && Volatile.Read(ref reactor._giving) is null)
            {
                scratch[giving++] = reactor;
            }
            if (reactor._loadPeak < average)
            {
                scratch[size + taking++] = reactor;
            }
        }
        Volatile.Write(ref fleet.Average, average);
        Sort(scratch.AsSpan(0, giving), static (a, b) => b._loadPercent - a._loadPercent);
        Sort(scratch.AsSpan(size, taking), static (a, b) => a._loadPeak - b._loadPeak);

        bool soon = false;
        int next = 0;
        for (int i = 0; i < giving && next < taking; i++)
        {
            Reactor giver = scratch[i];
            if (Volatile.Read(ref giver._restUntil) > look)
            {
                continue;
            }
            if (Volatile.Read(ref giver._weighedFor) != look)
            {
                soon = true;
                continue;   // it weighs at the next look
            }

            double shed = giver._gain * (giver._loadPercent - average);
            var assignment = new Assignment(look);
            while (shed >= 1 && next < taking && assignment.Count < MaxTakers)
            {
                // Being given to, unless its giver is stopping or no longer the fleet's member in its place (it left, or a
                // reactor restarted there replaced it): such a one gives to nobody any more.
                Reactor taker = scratch[size + next++];
                if (Volatile.Read(ref taker._giver) is { } held && !held._stopRequested
                    && ReferenceEquals(fleet.Members[held._id], held))
                {
                    continue;
                }
                int points = (int)Math.Min(average - taker._loadPeak, shed);
                Volatile.Write(ref taker._giver, giver);
                assignment.Takers[assignment.Count] = taker;
                assignment.Budget[assignment.Count++] = (long)(points * giver._weightPerPoint);
                shed -= points;
            }
            if (assignment.Count > 0)
            {
                Volatile.Write(ref giver._assignment, assignment);
                soon = true;
            }
        }

        Volatile.Write(ref fleet.NextLook, soon ? now + RoundTicks : NextRegularLook(now));
    }

    private static bool ReadFor([NotNullWhen(true)] Reactor? reactor, long look)
        => reactor is not null && !reactor._stopRequested && Volatile.Read(ref reactor._loadLook) == look;

    // Insertion: a fleet is a few reactors.
    private static void Sort(Span<Reactor> reactors, Comparison<Reactor> order)
    {
        for (int i = 1; i < reactors.Length; i++)
        {
            Reactor reactor = reactors[i];
            int j = i - 1;
            for (; j >= 0 && order(reactors[j], reactor) > 0; j--)
            {
                reactors[j + 1] = reactors[j];
            }
            reactors[j + 1] = reactor;
        }
    }

    private void BeginGiving(Assignment assignment, long now)
    {
        if (_stopRequested || now > assignment.Look + 2)   // stuck past its round, or stopping: they aren't its any more
        {
            LetGo(assignment);
            return;
        }

        // Each connection goes with a chance in proportion to its weight, such that over a whole cycle of them those that go
        // add up to what is to go: by the squares of the weights of all of them.
        long total = 0;
        for (int i = 0; i < assignment.Count; i++)
        {
            total += assignment.Budget[i];
        }
        _pickPerWeight = total / Math.Max(1.0, _cycleWeightSq);
        _givingTicks = _loadPercent >= SaturatedPercent ? SaturatedGivingTicks : 1;
        _dealNext = 0;
        _gave = false;
        Volatile.Write(ref _giving, assignment);
    }

    // A round of giving is over. One that could give nothing (one connection is all its load, or pinned ones are) isn't
    // paired again before the next look at the interval, so its takers are the others'.
    private void EndGiving(long now)
    {
        if (_gave)
        {
            _judgeGain = true;
        }
        else
        {
            Volatile.Write(ref _restUntil, NextRegularLook(now));
        }
        ReleaseTakers();
    }

    private void ReleaseTakers()
    {
        if (_giving is { } giving)
        {
            Volatile.Write(ref _giving, null);
            LetGo(giving);
        }
    }

    private void LetGo(Assignment assignment)
    {
        for (int i = 0; i < assignment.Count; i++)
        {
            LetGo(assignment.Takers[i]);
        }
    }

    // Only while the taker's _giver still names this reactor: once this one is stopping, or no longer the fleet's member in
    // its place, a look can pair the taker with another (Pair), the one restarted in its place say, and that pairing stays.
    private void LetGo(Reactor taker) => Interlocked.CompareExchange(ref taker._giver, null, this);

    // A completion while weighing or giving: dispatched as any other, and a receive timed, its handler's part included, and
    // charged to its connection. Otherwise the loop calls the dispatchers directly, which weigh nothing.
    private void DispatchWeighed(in IoUringCqe cqe)
    {
        if ((byte)(cqe.user_data >> KindShift) != KindTcpRecv)
        {
            Dispatch(in cqe);
            return;
        }
        long started = Stopwatch.GetTimestamp();
        Dispatch(in cqe);
        if (cqe.res > 0 && ConnAt((int)(uint)cqe.user_data, (ushort)(cqe.user_data >> GenShift)) is { } conn)
        {
            Weigh(conn, Stopwatch.GetTimestamp() - started);
        }
    }

    private void Dispatch(in IoUringCqe cqe)
    {
        if (_incremental)
        {
            DispatchIncremental(in cqe);
        }
        else
        {
            DispatchSharedRing(in cqe);
        }
    }

    // Weighing, what a connection's receives take adds up for the look. Giving, each connection is looked at once, as it
    // first comes by: by what it weighed for that look, or by what this completion took if it weighed nothing then.
    private void Weigh(TcpConnection conn, long took)
    {
        if (_giving is { } giving)
        {
            if (conn.WeighedTick != -giving.Look)
            {
                long weighs = conn.WeighedTick == giving.Look ? conn.Weight : took;
                conn.WeighedTick = -giving.Look;
                Give(conn, weighs, giving);
            }
            return;
        }

        long had = 0;
        if (conn.WeighedTick == _weighLook)
        {
            had = conn.Weight;
        }
        else
        {
            conn.WeighedTick = _weighLook;
            _weighedConns++;
        }
        conn.Weight = had + took;
        _weightSq += (2.0 * had + took) * took;
        _weight += took;
    }

    // At random, the heavier the likelier, and not one that moved a moment ago; dealt round-robin to the takers with room
    // for it, so that connections which send together go to different ones. A tenth over a taker's room is near enough:
    // of two that weigh the same, neither would go to one with room for one of them, as measured, otherwise.
    private void Give(TcpConnection conn, long weighs, Assignment giving)
    {
        if (NowMs - conn.MoveSinceMs < MoveCooldownMs || Random.Shared.NextDouble() >= _pickPerWeight * weighs)
        {
            return;
        }
        for (int k = 0; k < giving.Count; k++)
        {
            int i = (_dealNext + k) % giving.Count;
            Reactor taker = giving.Takers[i];
            long room = giving.Budget[i];
            if (weighs > room + room / 10 || NowMs - Volatile.Read(ref taker._tickedAtMs) > LoadStaleMs)
            {
                continue;
            }
            if (StartMove(conn, taker))
            {
                giving.Budget[i] = room - weighs;
                _dealNext = i + 1;
                _gave = true;
            }
            return;
        }
    }
}
