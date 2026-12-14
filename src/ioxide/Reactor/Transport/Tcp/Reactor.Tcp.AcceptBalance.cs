using System.Runtime.CompilerServices;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// Which reactor serves a new connection (<see cref="TcpOptions.BalanceAccepts"/>). The kernel hands each one to a
/// reactor's listener by a hash of its addresses, however busy that reactor is. A busy one hands the socket on before the
/// connection has anything that ties it to a reactor: no buffer, no recv, no handler.
/// </summary>
public sealed unsafe partial class Reactor
{
    /// <summary>Under this share of its last tick on a CPU a reactor has room for what it accepts, and serves it.</summary>
    private const int ForwardFromPercent = 50;

    /// <summary>How much less busy, in points, the one it hands a socket to has to be: within this the two count as even.</summary>
    private const int ForwardGapPercent = 10;

    /// <summary>A reading older than this is a reactor stuck in something, which is handed nothing.</summary>
    private const int ReadingStaleMs = 2 * TickMs;

    // The reactors sharing one ServerConfig, by ShardIndex. Empty with the option off, which is all an accept looks at then.
    private static readonly ConditionalWeakTable<ServerConfig, Reactor?[]> AcceptFleets = new();
    private Reactor?[] _acceptFleet = [];

    // The share of its last tick its thread was on a CPU, when the ticker read it, and the thread's CPU time then.
    private int _cpuPercent;
    private long _cpuReadAtMs;
    private long _cpuNsAtRead;

    // In incremental mode, the group ids it had left then: one with none sheds what it is handed.
    private int _gidsLeftAtRead;

    private long _acceptsForwarded;

    /// <summary>Connections this reactor accepted and handed to a less busy one (<see cref="TcpOptions.BalanceAccepts"/>).</summary>
    public long AcceptsForwarded => Volatile.Read(ref _acceptsForwarded);

    // An accepted socket on its way to the reactor that is to serve it, and the port it came in on.
    private sealed record Accepted(Reactor Target, int Fd, ushort Port);

    // Before the loop.
    private void JoinAcceptFleet()
    {
        if (!_tcp.BalanceAccepts || ShardCount <= 1 || (uint)_id >= (uint)ShardCount)
        {
            return;
        }

        _cpuNsAtRead = Native.ThreadCpuNs;
        _cpuReadAtMs = Native.MonotonicMs;
        _acceptFleet = AcceptFleets.GetValue(_config, static config => new Reactor?[config.ReactorCount]);
        Volatile.Write(ref _acceptFleet[_id], this);
        AddTicker(ReadCpuPercent);
    }

    // At its teardown, unless a reactor restarted in its place has taken its slot.
    private void LeaveAcceptFleet()
    {
        if (_acceptFleet.Length > 0)
        {
            Interlocked.CompareExchange(ref _acceptFleet[_id], null, this);
        }
    }

    private void ReadCpuPercent()
    {
        long cpuNs = Native.ThreadCpuNs;
        long nowMs = Native.MonotonicMs;
        Volatile.Write(ref _cpuPercent, (int)((cpuNs - _cpuNsAtRead) / (10_000 * Math.Max(1, nowMs - _cpuReadAtMs))));
        if (_incremental)
        {
            Volatile.Write(ref _gidsLeftAtRead, _freeGids!.Count);
        }
        Volatile.Write(ref _cpuReadAtMs, nowMs);
        _cpuNsAtRead = cpuNs;
    }

    // False, and the socket stays. A stop there closes it, from the queue if need be (DrainStoppedPosts). Of what it accepts
    // it hands on the share it is busier by: all of it next to an idle reactor, half next to one half as busy. All of it
    // every time would leave the two swapped at the next tick when what it accepts is what keeps it busy.
    private bool ForwardAccept(int fd, ushort port)
    {
        if (LessBusyPeer() is not { } target || Random.Shared.Next(_cpuPercent) >= _cpuPercent - Volatile.Read(ref target._cpuPercent))
        {
            return false;
        }

        Volatile.Write(ref _acceptsForwarded, _acceptsForwarded + 1);
        target.ScheduleOnReactor(StartAccepted, new Accepted(target, fd, port));
        return true;
    }

    // While this one is busy: the lighter of two other reactors picked at random, if it is enough less busy. Not the
    // lightest of all, which every busy reactor reading the same loads would pile onto until the next tick.
    private Reactor? LessBusyPeer()
    {
        int own = _cpuPercent;
        if (own < ForwardFromPercent)
        {
            return null;
        }

        Reactor?[] fleet = _acceptFleet;
        int others = fleet.Length - 1;
        int a = Random.Shared.Next(others);
        int b = (a + 1 + Random.Shared.Next(others - 1)) % others;   // another one, where there are two
        Reactor? first = fleet[a < _id ? a : a + 1], second = fleet[b < _id ? b : b + 1];
        int firstLoad = LoadAsTarget(first), secondLoad = LoadAsTarget(second);
        return Math.Min(firstLoad, secondLoad) > own - ForwardGapPercent ? null : firstLoad <= secondLoad ? first : second;
    }

    // Its last reading; none for a reactor that is stopping, stuck in something (its tick overdue), or out of group ids then.
    private int LoadAsTarget(Reactor? reactor)
        => reactor is null || reactor._stopRequested || NowMs - Volatile.Read(ref reactor._cpuReadAtMs) > ReadingStaleMs
            || (reactor._incremental && Volatile.Read(ref reactor._gidsLeftAtRead) <= 0)
            ? int.MaxValue
            : Volatile.Read(ref reactor._cpuPercent);

    private static readonly Action<object?> StartAccepted = static state =>
    {
        var accepted = (Accepted)state!;
        accepted.Target.StartForwarded(accepted);
    };

    // One that comes once the stop has begun is closed, as an accept is from the stop on.
    private void StartForwarded(Accepted accepted)
    {
        if (_stopRequested)
        {
            close(accepted.Fd);
            return;
        }
        StartConnection(accepted.Fd, accepted.Port);
    }
}
