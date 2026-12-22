using System.Runtime.CompilerServices;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// Which reactor serves a new connection (<see cref="TcpOptions.AcceptBalance"/>). The kernel gives each one to a reactor's
/// listener by a hash of its addresses, however busy that reactor is. That one looks at one other, each in turn, and hands
/// the socket over if the other, with it, is at most half as far behind (<see cref="LoadCard"/>). The better of two reactors
/// picked blindly is most of what the best of all would bring, and it never sends everyone to the same one. The socket goes
/// before anything ties the connection to a reactor: no buffer, no recv, no handler.
/// </summary>
public sealed unsafe partial class Reactor
{
    // The cards of the reactors sharing one ServerConfig, by ShardIndex.
    private static readonly ConditionalWeakTable<ServerConfig, LoadCard?[]> AcceptFleets = new();

    // Null with the option off, and for a reactor alone or numbered out of its fleet.
    private LoadCard? _loadCard;
    private LoadCard?[] _acceptFleet = [];

    // The other it looked at last, by ShardIndex.
    private int _lookedAt;

    // How long its last pass ran, by the loop's clock (WaitForCompletions).
    private int _lastPassMs;

    private long _acceptsForwarded;

    /// <summary>
    /// Sockets this reactor accepted and handed to one less far behind (<see cref="TcpOptions.AcceptBalance"/>). One that
    /// finds the other stopping, or in incremental mode out of group ids, is closed there, and counts here all the same.
    /// </summary>
    public long AcceptsForwarded => Volatile.Read(ref _acceptsForwarded);

    // An accepted socket on its way to the reactor that is to serve it, and the port it came in on.
    private sealed record Accepted(Reactor Target, int Fd, ushort Port);

    // From the constructor, so the card is there for a Stop that comes before the loop to mark.
    private void InitAcceptBalance()
    {
        if (!_tcp.AcceptBalance || ShardCount <= 1 || (uint)_id >= (uint)ShardCount)
        {
            return;
        }
        _loadCard = new LoadCard(this);
        _acceptFleet = AcceptFleets.GetValue(_config, static config => new LoadCard?[config.ReactorCount]);
        _lookedAt = _id;
    }

    // Before the loop: the others may hand it sockets from then on.
    private void JoinAcceptFleet()
    {
        if (_loadCard is not null)
        {
            Volatile.Write(ref _acceptFleet[_id], _loadCard);
        }
    }

    // On a fault and at the teardown, first. The slot is left to a reactor restarted in its place, if one has taken it.
    private void LeaveAcceptFleet()
    {
        if (_loadCard is not null)
        {
            Interlocked.CompareExchange(ref _acceptFleet[_id], null, _loadCard);
        }
    }

    // Each pass, with what it found ready. That alone would miss a reactor held up by a few slow handlers while little else
    // comes in: hence the time its last pass took.
    private void PublishBacklog(uint ready)
        => Volatile.Write(ref _loadCard!.Backlog, HasRoom ? (int)ready + _lastPassMs : LoadCard.NoRoom);

    // Not once it stops, nor with recvs waiting for a buffer of the shared ring, nor in incremental mode with an eighth of
    // its group ids left, which are for what is on its way: a connection that finds none is closed.
    private bool HasRoom => !_stopRequested && (_incremental ? _freeGids!.Count > _maxConnections / 8 : _recvStarved.Count == 0);

    // False, and the socket stays. A stop there closes it, from the queue if need be (DrainStoppedPosts).
    private bool ForwardAccept(int fd, ushort port)
    {
        LoadCard?[] fleet = _acceptFleet;
        int other = _lookedAt + 1 < fleet.Length ? _lookedAt + 1 : 0;
        if (other == _id)
        {
            other = other + 1 < fleet.Length ? other + 1 : 0;
        }
        _lookedAt = other;
        if (Volatile.Read(ref fleet[other]) is not { } taker || !_loadCard!.HandsTo(taker))
        {
            return false;
        }

        Volatile.Write(ref _acceptsForwarded, _acceptsForwarded + 1);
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
        if (_stopRequested)
        {
            close(accepted.Fd);
            return;
        }
        StartConnection(accepted.Fd, accepted.Port);
    }
}
