using System.Runtime.CompilerServices;

namespace ioxide;

/// <summary>
/// Which reactor serves a new connection (<see cref="TcpOptions.AcceptBalance"/>). The kernel gives each one to a reactor's
/// listener by a hash of its addresses, however busy that reactor is. That one looks at one other, each in turn, and hands
/// the socket over if the other, with it, is at most half as far behind. Were it to look at all of them, every reactor
/// would find the same best one. The socket goes before anything ties the connection to a reactor: no buffer, no recv, no
/// handler.
///
/// A reactor is handed one socket at most for every three it accepts itself, so a third more than its share. How far behind
/// it is says nothing of the connections it was just handed, whose load may take a while to show: without that bound, all
/// would go to the one that looks idle until it is swamped, and then to the next.
/// </summary>
public sealed unsafe partial class Reactor
{
    // The reactors sharing one ServerConfig, by ShardIndex.
    private static readonly ConditionalWeakTable<ServerConfig, Reactor?[]> AcceptFleets = new();

    // What a millisecond in handlers weighs, in completions waiting: anything from 4 to 40 balances as well.
    private const int PointsPerMs = 10;

    // The backlog of a reactor that can take no connection: far more than any other's.
    private const int NoRoom = int.MaxValue / 2;

    // How many of the sockets it may be handed it can save up.
    private const int MostToTake = 4;

    // Null with the option off, and for a reactor alone or numbered out of its fleet.
    private Reactor?[]? _acceptFleet;

    // How far behind it is, for the others to read: the completions its last pass found ready, and PointsPerMs for each
    // millisecond of _passMs.
    private int _backlog;

    // When the pass it is in began, by which the others see that a handler holds it up; long.MaxValue while it waits.
    private long _passStartMs = long.MaxValue;

    // Its connections that wait for an answer (SetUnanswered): work to come that is not ready yet, with a client that stays
    // silent for now, or a handler that waits for something.
    private int _unanswered;

    // How long its passes run, by the loop's clock (WaitForCompletions): the last one, or half of what this was before it if
    // that is more, as a slow handler's pass is often followed by a quick one, with the end of its send.
    private int _passMs;

    // How many sockets the others may still hand it: one more with each that it accepts itself.
    private int _mayTake = MostToTake;

    // The other it looked at last, by ShardIndex.
    private int _lookedAt;

    private long _acceptsForwarded;

    /// <summary>
    /// Sockets this reactor accepted and handed to one less far behind (<see cref="TcpOptions.AcceptBalance"/>). One that
    /// finds the other stopping is closed there, and counts here all the same.
    /// </summary>
    public long AcceptsForwarded => Volatile.Read(ref _acceptsForwarded);

    // An accepted socket on its way to the reactor that is to serve it, with the port it came in on and who handed it on: null
    // for one on its way back.
    private sealed record Accepted(Reactor Target, Reactor? From, int Fd, ushort Port);

    // Before the loop: the others may hand it sockets from then on.
    private void JoinAcceptFleet()
    {
        if (!_tcp.AcceptBalance || ShardCount <= 1 || (uint)_id >= (uint)ShardCount)
        {
            return;
        }
        _acceptFleet = AcceptFleets.GetValue(_config, static config => new Reactor?[config.ReactorCount]);
        _lookedAt = _id;
        Volatile.Write(ref _acceptFleet[_id], this);
    }

    // On a fault and at the teardown. The slot is left to a reactor restarted in its place, if one has taken it.
    private void LeaveAcceptFleet()
    {
        if (_acceptFleet is not null)
        {
            Interlocked.CompareExchange(ref _acceptFleet[_id], null, this);
        }
    }

    // As each pass begins, with what it found ready.
    private void PublishBacklog(uint ready)
    {
        Volatile.Write(ref _backlog, HasRoom ? (int)ready + _unanswered + PointsPerMs * _passMs : NoRoom);
        Volatile.Write(ref _passStartMs, NowMs);
    }

    // True as a connection opens and with all it sends, false once something is sent to it, and as it goes.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void SetUnanswered(TcpConnection conn, bool unanswered)
    {
        if (conn.Unanswered != unanswered)
        {
            conn.Unanswered = unanswered;
            _unanswered += unanswered ? 1 : -1;
        }
    }

    // Not with recvs waiting for a buffer of the shared ring, nor in incremental mode with every group id taken.
    private bool HasRoom => _incremental ? _freeGids!.Count > 0 : _recvStarved.Count == 0;

    // How far behind it is to another reactor: the further the longer its pass has run, and once it stops, out of reach.
    private long BacklogAt(long nowMs)
        => _stopRequested ? NoRoom : Volatile.Read(ref _backlog) + PointsPerMs * Math.Max(0, nowMs - Volatile.Read(ref _passStartMs));

    // Another reactor hands it one, if it may.
    private bool TryTake()
    {
        int left = Volatile.Read(ref _mayTake);
        return left > 0 && Interlocked.CompareExchange(ref _mayTake, left - 1, left) == left;
    }

    // False, and the socket stays. A stop there closes it, from the queue if need be (DrainStoppedPosts).
    private bool ForwardAccept(int fd, ushort port)
    {
        if (Volatile.Read(ref _mayTake) < MostToTake)
        {
            Interlocked.Increment(ref _mayTake);
        }

        // The others in turn.
        do
        {
            _lookedAt = _lookedAt + 1 < _acceptFleet!.Length ? _lookedAt + 1 : 0;
        }
        while (_lookedAt == _id);
        if (Volatile.Read(ref _acceptFleet[_lookedAt]) is not { } other)
        {
            return false;   // not running
        }

        // Without room here it goes to any that has some: kept, it might be closed.
        long backlog = other.BacklogAt(Native.MonotonicMs);
        if (HasRoom ? (backlog + 1) * 3 > _backlog || !other.TryTake() : backlog >= NoRoom)
        {
            return false;
        }

        Volatile.Write(ref _acceptsForwarded, _acceptsForwarded + 1);
        other.ScheduleOnReactor(StartAccepted, new Accepted(other, this, fd, port));
        return true;
    }

    // One that comes once the stop has begun is closed, as an accept is from the stop on. One that fails to start faults
    // the reactor, as one it accepted itself does (DrainPostQ lets it through).
    private static readonly Action<object?> StartAccepted = static state =>
    {
        (Reactor target, Reactor? from, int fd, ushort port) = (Accepted)state!;
        if (target._stopRequested)
        {
            Native.close(fd);
        }
        else if (from is not null && target._incremental && target._freeGids!.Count == 0)
        {
            from.ScheduleOnReactor(StartAccepted!, new Accepted(from, null, fd, port));   // full since: it goes back, and stays
        }
        else
        {
            target.StartConnection(fd, port);
        }
    };
}
