using System.Runtime.CompilerServices;

namespace ioxide;

/// <summary>
/// Which reactor serves a new connection (<see cref="TcpOptions.AcceptBalance"/>). The kernel gives each one to a reactor's
/// listener by a hash of its addresses, however busy that reactor is. That one looks at one other, each in turn, and hands
/// the socket over if the other is at least 2 ms less behind (MinGainUs). Were it to look at all of them, every reactor
/// would find the same best one. The socket goes before anything ties the connection to a reactor: no buffer, no recv, no
/// handler.
///
/// How far behind a reactor is tells what it has to do now, and nothing of what a connection will bring that is new, or
/// quiet for now. So a reactor has only so many new ones from others at a time, and is handed none while those it was
/// handed give it more quiet ones than the rest have (MayTake). Where clients connect ahead of use, one that looks idle
/// would else end up with far more than its share, and be swamped once they all start.
/// </summary>
public sealed unsafe partial class Reactor
{
    // The reactors sharing one ServerConfig, by ShardIndex.
    private static readonly ConditionalWeakTable<ServerConfig, Reactor?[]> AcceptFleets = new();

    // What a completion waiting counts for: what it will take nobody knows, and anything from 25 to 250 balances as well.
    private const int CompletionUs = 100;

    // A hand-over wakes another thread, and the numbers compared are rough: it has to gain this much.
    private const int MinGainUs = 2000;

    // Null with the option off, and for a reactor alone or numbered out of its fleet.
    private Reactor?[]? _acceptFleet;

    // How far behind it was as the pass it is in began, for the others to read: how long the one before ran, and CompletionUs
    // for each completion this one found ready.
    private long _behindUs;

    // When the pass it is in began, by which the others see that a handler holds it up; long.MaxValue while it waits.
    private long _passStartMs = long.MaxValue;

    // How long its last pass ran, by the loop's clock (WaitForCompletions).
    private long _passMs;

    // What a connection brings is in the numbers above only while it is in use. One not used for so many milliseconds is
    // quiet, and one handed over is new for as many.
    private const int QuietMs = 3000;

    // Its new ones, and the sockets on their way to it.
    private int _handedLately;

    // Its quiet ones, and those of them it was handed.
    private int _quiet;
    private int _quietHandedOver;

    // For the others: how many were quiet at its last tick, and whether that was its fill of them (PublishQuiet).
    private int _quietAtTick;
    private bool _quietFull;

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
        Volatile.Write(ref _behindUs, _passMs * 1000 + ready * CompletionUs);
        Volatile.Write(ref _passStartMs, NowMs);
    }

    // The others ask these three of it while it goes on, so what they see may be a moment old.

    // In incremental mode, not with every group id taken: it closes what it accepts then.
    private bool HasRoom => !_incremental || _freeGids!.Count > 0;

    // Whether it may be handed one. Not while recvs wait for buffers of the shared ring: the new connection's would too. Not
    // while those that came that way lately are a sixteenth of its connections that are not quiet, and eight more: what is
    // opened together is often busy together. Quiet ones that are used again count from the next tick on: at once, they
    // would raise that limit just as they bring it work. Nor with its fill of quiet ones.
    private bool MayTake
        => (_incremental || _recvStarved.Count == 0)
           && Volatile.Read(ref _handedLately) < (TcpLive - _quietAtTick) / 16 + 8
           && !_quietFull;

    // How far behind it is: the further the longer its pass has run.
    private long BehindUsAt(long nowMs)
        => Volatile.Read(ref _behindUs) + 1000 * Math.Max(0, nowMs - Volatile.Read(ref _passStartMs));

    // False, and the socket stays. A stop there closes it, from the queue if need be (DrainStoppedPosts).
    private bool ForwardAccept(int fd, ushort port)
    {
        // The others in turn.
        do
        {
            _lookedAt = _lookedAt + 1 < _acceptFleet!.Length ? _lookedAt + 1 : 0;
        }
        while (_lookedAt == _id);
        if (Volatile.Read(ref _acceptFleet[_lookedAt]) is not { _stopRequested: false, HasRoom: true } other)
        {
            return false;   // not running, or it would close it
        }

        // Without room here it goes there whatever the limits, and however far behind that one is.
        if (HasRoom && (!other.MayTake || other.BehindUsAt(Native.MonotonicMs) + MinGainUs > _behindUs))
        {
            return false;
        }

        Interlocked.Increment(ref other._handedLately);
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
            Interlocked.Decrement(ref target._handedLately);
            from.ScheduleOnReactor(StartAccepted!, new Accepted(from, null, fd, port));   // full since: it goes back, and stays
        }
        else
        {
            try
            {
                target.StartConnection(ref fd, port, handedOver: from is not null);
            }
            finally
            {
                if (fd >= 0)
                {
                    Native.close(fd);   // it threw before the table had it
                }
            }
        }
    };

    // As the sweep checks a connection. One handed over is new for three seconds. Then, as any other, it is in use while it
    // sends and until it has not been used for three, and quiet until it is again (NoLongerQuiet). One that has ended is
    // neither (NoLongerCounted). Returns when that can next change by itself.
    private long CountQuiet(TcpConnection conn, long now)
    {
        if (conn.HandedOverMs > 0)
        {
            long newUntilMs = conn.HandedOverMs + QuietMs;
            if (now < newUntilMs)
            {
                return newUntilMs;
            }
            NoLongerNew(conn);
        }

        if (conn.CountedQuiet || conn.IsClosed)
        {
            return long.MaxValue;
        }
        long inUseUntilMs = (conn.FlushArmed ? now : conn.LastUsedMs) + QuietMs;
        if (now < inUseUntilMs)
        {
            return inUseUntilMs;
        }
        conn.CountedQuiet = true;
        _quiet++;
        _quietHandedOver += conn.HandedOverMs != 0 ? 1 : 0;
        return long.MaxValue;
    }

    // Of a quiet one: something came in on it, it sends, or it has ended.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void NoLongerQuiet(TcpConnection conn)
    {
        conn.CountedQuiet = false;
        _quiet--;
        _quietHandedOver -= conn.HandedOverMs != 0 ? 1 : 0;
        _nextCheckMs[conn.Slot] = Math.Min(_nextCheckMs[conn.Slot], NowMs + QuietMs);
    }

    // Of one that has ended for its handler: it will ask for nothing more, however long its client takes to close.
    internal void NoLongerCounted(TcpConnection conn)
    {
        NoLongerNew(conn);
        if (conn.CountedQuiet)
        {
            NoLongerQuiet(conn);
        }
    }

    private void NoLongerNew(TcpConnection conn)
    {
        if (conn.HandedOverMs > 0)
        {
            conn.HandedOverMs = -1;
            Interlocked.Decrement(ref _handedLately);
        }
    }

    // On every tick. Its fill of quiet ones is an eighth more than the reactors have on average and eight more. Only if as
    // many of them were handed to it: where one has few, as after a restart, the average is low, and the others are not full
    // for what they accepted themselves.
    private void PublishQuiet()
    {
        _quietAtTick = _quiet;
        long all = 0;
        int running = 0;
        foreach (Reactor? reactor in _acceptFleet!)
        {
            if (reactor is not null)
            {
                all += reactor._quietAtTick;
                running++;
            }
        }
        int average = (int)(all / Math.Max(1, running));
        _quietFull = Math.Min(_quietHandedOver, _quiet - average) >= average / 8 + 8;
    }
}
