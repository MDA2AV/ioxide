using System.Runtime.CompilerServices;

namespace ioxide;

/// <summary>
/// Which reactor serves a new connection (<see cref="TcpOptions.AcceptBalance"/>). The kernel gives each one to a reactor's
/// listener by a hash of its addresses, however busy that reactor is. That one looks at one other, each in turn, and hands
/// the socket over if the other is at least 2 ms less behind (MinGainUs). Were it to look at all of them, every reactor
/// would find the same best one. The socket goes before anything ties the connection to a reactor: no buffer, no recv, no
/// handler.
///
/// How far behind a reactor is tells what it has to do now, and nothing of what its connections will bring later. So it is
/// handed one only while few of them are ones it was handed (MayTake): where all stay quiet for a while first, one that
/// looks idle would else end up with far more than its share, and be swamped once they all start.
/// </summary>
public sealed unsafe partial class Reactor
{
    // The reactors sharing one ServerConfig, by ShardIndex.
    private static readonly ConditionalWeakTable<ServerConfig, Reactor?[]> AcceptFleets = new();

    // What a completion waiting counts for: what it will take nobody knows, and anything from 25 to 250 balances as well.
    private const int CompletionUs = 100;

    // A hand-over wakes another thread, and the numbers compared are rough: it has to gain this much.
    private const int MinGainUs = 2000;

    // How far behind a reactor is that can take no connection: far more than any other.
    private const long NoRoom = long.MaxValue / 2;

    // Null with the option off, and for a reactor alone or numbered out of its fleet.
    private Reactor?[]? _acceptFleet;

    // How far behind it was as the pass it is in began, for the others to read: how long the one before ran, and CompletionUs
    // for each completion this one found ready.
    private long _behindUs;

    // When the pass it is in began, by which the others see that a handler holds it up; long.MaxValue while it waits.
    private long _passStartMs = long.MaxValue;

    // How long its last pass ran, by the loop's clock (WaitForCompletions).
    private long _passMs;

    // Its connections that others handed it, and the sockets on their way to it.
    private int _handedOver;

    // The other it looked at last, by ShardIndex.
    private int _lookedAt;

    private long _acceptsForwarded;

    /// <summary>
    /// Sockets this reactor accepted and handed to one less far behind (<see cref="TcpOptions.AcceptBalance"/>). Those the
    /// other could not take count too: closed there if it was stopping, or sent back here if it had filled up.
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
    private void PublishBehind(uint ready)
    {
        Volatile.Write(ref _behindUs, HasRoom ? _passMs * 1000 + ready * CompletionUs : NoRoom);
        Volatile.Write(ref _passStartMs, NowMs);
    }

    // In incremental mode, not with every group id taken: it closes what it accepts then.
    private bool HasRoom => !_incremental || _freeGids!.Count > 0;

    // Whether it may be handed one. Not while recvs wait for buffers of the shared ring: the new connection's would too. And
    // only while fewer than an eighth of its connections, and four more, are ones it was handed. The others ask while it goes
    // on, so they may see it a few off.
    private bool MayTake
        => (_incremental || _recvStarved.Count == 0) && Volatile.Read(ref _handedOver) < TcpLive / 8 + 4;

    // How far behind it is to another reactor: the further the longer its pass has run, and once it stops, out of reach.
    private long BehindUsAt(long nowMs)
        => _stopRequested ? NoRoom : Volatile.Read(ref _behindUs) + 1000 * Math.Max(0, nowMs - Volatile.Read(ref _passStartMs));

    // False, and the socket stays. A stop there closes it, from the queue if need be (DrainStoppedPosts).
    private bool ForwardAccept(int fd, ushort port)
    {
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

        // Without room here it goes to the other if that has some, whatever the limit.
        long otherBehindUs = other.BehindUsAt(Native.MonotonicMs);
        if (HasRoom ? otherBehindUs + MinGainUs > _behindUs || !other.MayTake : otherBehindUs >= NoRoom)
        {
            return false;
        }

        Interlocked.Increment(ref other._handedOver);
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
        else if (from is not null && !target.HasRoom)
        {
            Interlocked.Decrement(ref target._handedOver);
            from.ScheduleOnReactor(StartAccepted!, new Accepted(from, null, fd, port));   // full since: it goes back, and stays
        }
        else
        {
            target.StartConnection(fd, port, handedOver: from is not null);
        }
    };
}
