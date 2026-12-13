using System.Diagnostics;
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
/// at most up to the average. The connections that go are spread over all that come by, the heavier the likelier, and dealt
/// round-robin to the takers, so that no taker gets a run of connections that send together. While a look pairs anyone the
/// next comes three ticks later; otherwise at the interval.
/// </remarks>
public sealed unsafe partial class Reactor
{
    /// <summary>
    /// How far above the fleet's average load, in points, a reactor gives connections away, to ones below the average.
    /// </summary>
    private const int DeadbandPercent = 10;

    /// <summary>
    /// From this reading on a reactor is saturated, and how far behind it is nobody can say. It gives from here even when
    /// that is within <see cref="DeadbandPercent"/> of the average, all of its distance from the average at once, which is
    /// never too much, and fills its takers up to where they would give rather than to the average, which counts it as 100.
    /// </summary>
    private const int SaturatedPercent = 95;

    /// <summary>The most takers one giver deals connections to in a round.</summary>
    private const int MaxTakers = 8;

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

    // A look's pairing of one giver: its takers, the weight that may still go to each, and of a connection that comes by,
    // the chance per unit of its weight that it goes.
    internal sealed class Assignment(long look)
    {
        public readonly long Look = look;
        public readonly Reactor[] Takers = new Reactor[MaxTakers];
        public readonly long[] Budget = new long[MaxTakers];
        public int Count;
        public double PickPerWeight;
    }

    private static readonly ConditionalWeakTable<ServerConfig, Fleet> Fleets = new();
    private Fleet? _fleetOf;
    private Reactor?[] _fleet = [];   // its members, for ReturnLate too
    private int _lookTicks;           // TcpOptions.RebalanceIntervalMs, in ticks

    // Its reading for a look: how busy it was over the last tick before it, and over the busier of the two.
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
    private long _weighLook;                  // the look it measures for, and the weights being taken are for
    private long _weight;                     // of its receives over the second tick, and the squares of its connections'
    private double _weightSq;                 // weights, summed: Pair reads them, before the next look's ticks reset them
    private long _weighedFor = long.MinValue; // the last look it weighed for

    private Assignment? _assignment;          // a look's pairing, not taken up yet
    private Assignment? _giving;              // the one it gives by, until its next tick
    private int _dealNext;                    // the taker the next connection to go is offered to first
    private double _credit;                   // towards the next connection to go
    private bool _gave;                       // in its last round; its next reading then judges the gain
    private Reactor? _giver;                  // the one giving to this reactor
    private long _restUntil = long.MinValue;  // a giver that could give nothing isn't paired before this look
    private double _gain = GainStart;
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

    // The reading from which a reactor gives at a look of this average: 10 points over it, or saturated if that is less,
    // though never under the average.
    private static int GiveFrom(int average) => Math.Clamp(SaturatedPercent, average, average + DeadbandPercent);

    private void BalanceTick()
    {
        Fleet fleet = _fleetOf!;
        long now = NowMs / TickMs;
        Volatile.Write(ref _tickedAtMs, NowMs);
        if (_giving is not null)
        {
            EndGiving(now);   // a round lasts until the giver's next tick
        }

        long look = Volatile.Read(ref fleet.NextLook);
        if (_measuring && _weighLook != look)
        {
            _measuring = false;   // its look was paired without it, and the next is another
        }
        if (now >= look - ReadTicks && now < look && !_measuring)
        {
            BeginMeasuring(look);
        }
        else if (now == look - 1 && _measuring && _firstPercent < 0)
        {
            _firstPercent = Reading();   // the first of the two ticks
            StartReading();

            // It weighs over the second if it may give at the look by the first, and doesn't rest.
            _weighWindow = !_stopRequested && _restUntil <= look && _firstPercent >= GiveFrom(Volatile.Read(ref fleet.Average));
            _weight = 0;
            _weightSq = 0;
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

        if (Interlocked.Exchange(ref _assignment, null) is { } assignment)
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
            _weighedFor = look;
        }

        // The first reading after a give that moved anything: below the average it gave too much, still where it gives it
        // could have given more.
        if (_gave)
        {
            _gave = false;
            int average = Volatile.Read(ref _fleetOf!.Average);
            if (last < average - DeadbandPercent)
            {
                _gain = Math.Max(GainMin, _gain / 2);
            }
            else if (last >= GiveFrom(average))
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
            if (reactor is not null && !reactor._stopRequested && Volatile.Read(ref reactor._loadLook) == look)
            {
                sum += reactor._loadPercent;
                scratch[read++] = reactor;
            }
        }
        int average = (int)(sum / Math.Max(1, read));
        int giveFrom = GiveFrom(average);
        Volatile.Write(ref fleet.Average, average);

        int giving = 0, taking = 0;
        for (int i = 0; i < read; i++)
        {
            Reactor reactor = scratch[i];
            if (reactor._loadPercent >= giveFrom)
            {
                scratch[giving++] = reactor;   // over the ones read, at i or before
            }
            else if (reactor._loadPeak < average)
            {
                scratch[size + taking++] = reactor;
            }
        }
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
            soon = true;
            if (Volatile.Read(ref giver._weighedFor) != look)
            {
                continue;   // it weighs at the next look
            }

            bool saturated = giver._loadPercent >= SaturatedPercent;
            int fillTo = saturated ? giveFrom : average;
            double shed = (saturated ? GainMax : giver._gain) * (giver._loadPercent - average);
            double perPoint = giver._weight / (double)Math.Max(1, giver._loadPercent);   // of its weight, a point of its load
            long total = 0;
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
                int points = (int)Math.Min(fillTo - taker._loadPeak, shed);
                long budget = (long)(points * perPoint);
                Volatile.Write(ref taker._giver, giver);
                assignment.Takers[assignment.Count] = taker;
                assignment.Budget[assignment.Count++] = budget;
                total += budget;
                shed -= points;
            }
            if (assignment.Count > 0)
            {
                // So that over its connections as they came by, what goes adds up to the budgets: the total over the sum of
                // their squared weights, as each goes with a chance of its weight times this.
                assignment.PickPerWeight = total / Math.Max(1.0, giver._weightSq);
                Volatile.Write(ref giver._assignment, assignment);
            }
        }

        Volatile.Write(ref fleet.NextLook, soon ? now + RoundTicks : NextRegularLook(now));
    }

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
        _credit = 0.5;
        _dealNext = 0;
        _gave = false;
        Volatile.Write(ref _giving, assignment);
    }

    // A round of giving is over. One that could give nothing gives more next time, up to all of its distance from the
    // average; that too failing, one connection is all its load, or pinned ones are, so it isn't paired again before the
    // next look at the interval, and its takers are the others'.
    private void EndGiving(long now)
    {
        if (!_gave)
        {
            if (_gain < GainMax)
            {
                _gain = Math.Min(GainMax, _gain * 1.5);
            }
            else
            {
                Volatile.Write(ref _restUntil, NextRegularLook(now));
            }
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

        long had = conn.WeighedTick == _weighLook ? conn.Weight : 0;
        conn.WeighedTick = _weighLook;
        conn.Weight = had + took;
        _weightSq += (2.0 * had + took) * took;   // what the square of its weight grew by
        _weight += took;
    }

    // A connection adds its weight's worth of chances to a credit, and goes as that reaches one: the heavier the likelier,
    // and the ones that go spread over all that come by. It goes to the next taker in turn with room for it, so that ones
    // which send together go to different takers; one that can't go leaves the credit to the next. A tenth over a taker's
    // room still fits, as both are measured.
    private void Give(TcpConnection conn, long weighs, Assignment giving)
    {
        if ((_credit += giving.PickPerWeight * weighs) < 1)
        {
            return;
        }
        for (int k = 0; k < giving.Count; k++)
        {
            int i = (_dealNext + k) % giving.Count;
            Reactor taker = giving.Takers[i];
            long room = giving.Budget[i];
            if (weighs <= room + room / 10 && NowMs - Volatile.Read(ref taker._tickedAtMs) <= LoadStaleMs && StartMove(conn, taker))
            {
                giving.Budget[i] = room - weighs;
                _credit -= 1;
                _dealNext = i + 1;
                _gave = true;
                return;
            }
        }
    }
}
