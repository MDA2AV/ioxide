namespace ioxide;

/// <summary>
/// What a connection needs to change reactors (<see cref="TcpOptions.Rebalance"/>, Reactor.Tcp.Move.cs): whose it is, and
/// whether it is idle as TCP sees it. Nothing here knows which protocol it carries.
/// </summary>
public sealed unsafe partial class TcpConnection
{
    // The reactor serving it: the one whose table it is in, or was in until the one it was given to takes it. Only the
    // taker writes it (or StrandOn, for a taker that stopped first), so what another thread sends to it meanwhile reaches
    // the giver, which passes it on.
    private Reactor _reactor;

    // What only a connection that can move keeps (ConnectionMove), made the first time one of a fleet's reactors takes this
    // object (Track) and kept for its later lives. One that can't move has this one reference for all of it, so the fields
    // its requests touch lie as they did before connections could move.
    private ConnectionMove? _move;

    // Its side object, made if need be with what a connection outside a move has: its reactor, at home, going nowhere.
    private ConnectionMove Moving => _move ?? MakeMove();

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private ConnectionMove MakeMove() => _move = new ConnectionMove { Home = _reactor, Destination = _reactor };

    // Before Movable is set: a connection that can move has its side object.
    internal void PrepareMove() => _ = Moving;

    internal Reactor Destination => _move is { } move ? Volatile.Read(ref move.Destination) : _reactor;

    // A taker that couldn't take it sends it back: home is where it is going now, though it is still the taker's to the
    // home's own thread until home takes it again.
    internal void HeadFor(Reactor home) => Volatile.Write(ref Moving.Destination, home);

    // A stopped reactor that was to take it never did, and closed it: it is that one's, for every thread, so what follows
    // it there ends as what was posted to that reactor did.
    internal void StrandOn(Reactor stopped)
    {
        ConnectionMove move = Moving;
        Volatile.Write(ref move.Destination, stopped);
        Volatile.Write(ref move.Home, stopped);
        Volatile.Write(ref _reactor, stopped);
    }

    /// <summary>
    /// The reactor this connection is on. It changes only under <see cref="TcpOptions.Rebalance"/>, while a read waits, so
    /// after every read it can be another one than before.
    /// </summary>
    /// <remarks>
    /// While it is on its way to another reactor it is that one to the thread of the reactor it left, and the one it left
    /// to every other thread, as that one passes on what it is sent.
    ///
    /// On that reactor's own thread it doesn't change until the code running there returns or waits. Anywhere else it can
    /// change at any moment: what must run on the connection's reactor switches to <see cref="RingHost"/>, which follows it
    /// (<c>await new ReactorSwitch(connection.RingHost)</c>), rather than to the reactor this returned.
    /// </remarks>
    public Reactor Reactor
    {
        get
        {
            if (!Movable)
            {
                return _reactor;   // never another one
            }

            // In this order: a home read here that a later reactor wrote brings that reactor's own arrival with it, so
            // the read below then finds it, and not this thread's.
            Reactor home = _move is { } move ? Volatile.Read(ref move.Home) : _reactor;
            Reactor serving = Volatile.Read(ref _reactor);
            return serving.OnReactorThread ? home : serving;
        }
    }

    /// <summary>
    /// Keeps the connection on its reactor while set: for code that holds on to something of its reactor's across a read,
    /// a transaction on one of its database connections, say. Set by the code that reads from the connection, before the
    /// read. Reset with the connection's life. Only <see cref="TcpOptions.Rebalance"/> ever moves one.
    /// </summary>
    /// <remarks>
    /// Pins don't nest: code that pins a connection for a while sets back what it found, as
    /// <see cref="ioxide.tls.TlsService.AcceptAsync"/> does, and doesn't unpin one that somebody else pinned.
    /// </remarks>
    public bool Pinned { get; set; }

    // Where it is in a move, on its reactor's thread. With none, its recv is armed as ever.
    internal const int MoveNone       = 0;
    internal const int MoveCancelling = 1;   // its recv is being cancelled
    internal const int MoveWaiting    = 2;   // no recv armed: what the peer sends stays in the socket until the next one is
    internal const int MoveGiven      = 3;   // out of the giver's table, not in the taker's yet

    // Kept by the side object; a connection without one is in no move.
    internal int MoveState
    {
        get => _move is { } move ? move.State : MoveNone;
        set => Moving.State = value;
    }

    /// <summary>Where it is going. Meaningful in a move; written with its state.</summary>
    internal Reactor? MoveTo
    {
        get => _move?.To;
        set => Moving.To = value;
    }

    /// <summary>When its recv was cancelled.</summary>
    internal long MoveSinceMs
    {
        get => _move?.SinceMs ?? 0;
        set => Moving.SinceMs = value;
    }

    // The tags of its operations name its slot and this, which the reactor gives it with the slot (Track): a new one on
    // every reactor it comes to, where Generation stays with the life.
    internal int TagGen;

    // Whether it can be given to another reactor: its reactor is one of a fleet (TcpOptions.Rebalance). Set with the slot.
    // Without it, what it hands back goes the way it did before connections moved, and nothing counts it.
    internal bool Movable;

    // What its receives carry, to tell a buffer handed back after the life it was received in; set with the slot. Without
    // moves its tag, which the reactor checks as it takes the buffer back, as before connections moved. With them its life,
    // which the hand-back checks, as a tag from another reactor can be the same. All 32 bits of either, not the 16 a
    // completion's tag has room for: a buffer can come back any time after its life, and 65,536 connections later the
    // slot's tenant has the same low 16 bits of a tag, as 65,536 lives later the object has of a life (#668).
    internal int Stamp;

    // What its receives took over the tick its reactor last weighed it in (TcpOptions.Rebalance), and for which look: the
    // look's number, or minus it once it was looked at for giving.
    internal long Weight
    {
        get => _move?.Weight ?? 0;
        set => Moving.Weight = value;
    }

    internal long WeighedTick
    {
        get => _move?.WeighedTick ?? long.MinValue;
        set => Moving.WeighedTick = value;
    }

    // After the return itself: a reactor that sees it counted has the buffer, or has it queued. Only a connection that can
    // move counts (Movable), which has its side object.
    private void CountReturned()
    {
        ConnectionMove move = Moving;
        Volatile.Write(ref move.Returned, move.Returned + 1);
    }

    /// <summary>Recv buffers handed back in this life, by a connection that can move; none by another.</summary>
    internal long Returned => _move is { } move ? Volatile.Read(ref move.Returned) : 0;

    /// <summary>Everything received was taken, and handed back.</summary>
    internal bool HoldsNothing => _recv.IsEmpty() && _recv.TakenCount == Returned;

    /// <summary>A read waits, so the connection isn't closed either: its close would have ended it.</summary>
    internal bool ReadParked => Volatile.Read(ref _readWaiter) is { } waiter && waiter != Claimed && waiter != ClaimedWoken;

    /// <summary>Nothing can touch it but a completion of its reactor's, the send's included if one is in flight.</summary>
    internal bool IdleButForTheSend => ReadParked && HoldsNothing && !_fileRead.InFlight && !Pinned && !HandlerReleased;

    internal bool Idle => IdleButForTheSend && !FlushOutstanding;

    // The giver, on its thread, as it lets go: what its thread still does for the connection goes to the taker.
    internal void LeaveFor(Reactor target)
    {
        ConnectionMove move = Moving;
        move.State = MoveGiven;
        Slot = -1;   // which finds nothing
        Volatile.Write(ref move.Destination, target);
        Volatile.Write(ref move.Home, target);
    }

    // The taker, on its thread, with a slot of its own given to it.
    internal void ArriveOn(Reactor reactor)
    {
        // Its mark counted the buffers handed back to the reactor it left, which this one's count has nothing to do with:
        // here it was never restarted for any (Reactor.ParkStarvedRecv).
        StarvedRestartMark = 0;
        ConnectionMove move = Moving;
        move.State = MoveNone;
        move.To = null;
        move.Weight = 0;
        move.WeighedTick = long.MinValue;
        Volatile.Write(ref move.Destination, reactor);
        Volatile.Write(ref move.Home, reactor);
        Volatile.Write(ref _reactor, reactor);
    }

    /// <summary>
    /// Whether a write shutdown waits for a flush (<see cref="ShutdownWrite"/>). It was queued where the connection was,
    /// by whichever thread asked for it, so the taker queues it again.
    /// </summary>
    internal bool WriteShutdownDeferred => Volatile.Read(ref _writeShutdown) == 2;

    private void ClearMove()
    {
        Pinned = false;
        if (_move is { } move)
        {
            move.State = MoveNone;
            move.To = null;
            move.Weight = 0;
            move.WeighedTick = long.MinValue;
            Volatile.Write(ref move.Returned, 0);
        }
    }
}

/// <summary>
/// What a connection that can change reactors keeps beside it (<see cref="TcpOptions.Rebalance"/>), out of the connection
/// object: without Rebalance a connection is laid out as it was before connections could move, so what a request touches
/// of it lies on as few cache lines as it did. Made once per connection object, on the first reactor of a fleet to take
/// it, and kept for its later lives.
/// </summary>
internal sealed class ConnectionMove
{
    // The same as the reactor serving it, or the reactor it was given to. Only the thread of the one serving it writes it
    // (or StrandOn).
    internal Reactor Home = null!;

    // Where it is going while it is between two reactors, sent back home included, and where it is otherwise: what a hop
    // through its host follows once the reactor it was posted to has stopped (ConnectionHost.Hop).
    internal Reactor Destination = null!;

    // Its follower (TcpConnection.RingHost), made the first time it is asked for: the object's lives share it.
    internal ConnectionHost? RingHost;

    // Where it is in a move (TcpConnection.MoveNone and on), where to, and since when its recv was cancelled.
    internal int State;
    internal Reactor? To;
    internal long SinceMs;

    // TcpConnection.Weight and WeighedTick.
    internal long Weight;
    internal long WeighedTick = long.MinValue;

    // Recv buffers handed back, against those taken out of the queue. Not atomic: two threads returning at once can lose
    // one, and then the connection looks as if it held a buffer and stays where it is.
    internal long Returned;
}
