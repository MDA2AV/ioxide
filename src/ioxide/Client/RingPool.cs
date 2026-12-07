using System.Runtime.CompilerServices;

namespace ioxide;

/// <summary>
/// A pool of ring-native resources for one reactor (Postgres connections, read buffers). Rent,
/// use, return; when empty, renters queue FIFO. Waiter continuations run synchronously on the
/// returning thread, so an inline return resumes the next handler inline - the no-thread-pool
/// property holds under contention. A return from another thread sends the renter back to the
/// reactor it rented on.
/// </summary>
/// <remarks>
/// A reactor has one pool of a <typeparamref name="T"/>. A handler holds no pool: <see cref="RentAsync"/> rents from the
/// pool of the reactor whose thread calls it, never from a pool of a reactor the caller isn't running on. A handler whose
/// connection changed reactors (<see cref="TcpOptions.Rebalance"/>) goes on on the new reactor's thread, so it rents
/// from that reactor's pool. A rented resource can be handed to any thread, and <see cref="Return"/>, from any thread,
/// sends it back to the pool it came from.
/// </remarks>
public sealed class RingPool<T> : IDisposable where T : class
{
    // Each reactor's pool of T, the last one made for it.
    private static readonly ConditionalWeakTable<Reactor, RingPool<T>> s_pools = new();

    // Each resource's pool: the one it was added to.
    private static readonly ConditionalWeakTable<T, RingPool<T>> s_owners = new();

    // The pool of this thread's reactor, as last looked up; checked against the reactor before it is used.
    [ThreadStatic]
    private static RingPool<T>? t_current;

    private readonly Reactor _reactor;
    private readonly Stack<T> _idle = new();
    private readonly Queue<TaskCompletionSource<T>> _waiters = new();
    private readonly object _gate = new();
    private bool _disposed;   // written under _gate

    /// <summary>
    /// The pool of <paramref name="reactor"/>, made on any thread: the rents on that reactor's thread take it. Give it
    /// its resources with <see cref="Add"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException"><paramref name="reactor"/> has a pool of <typeparamref name="T"/>
    /// already, not disposed: a reactor has one, as every rent on its thread takes it.</exception>
    public RingPool(Reactor reactor)
    {
        _reactor = reactor;
        lock (s_pools)
        {
            if (s_pools.TryGetValue(reactor, out RingPool<T>? other) && !Volatile.Read(ref other._disposed))
            {
                throw new InvalidOperationException(
                    $"Reactor {reactor.ShardIndex} has a RingPool<{typeof(T).Name}> already: a reactor has one, as every rent on its thread takes it.");
            }
            s_pools.AddOrUpdate(reactor, this);
        }
    }

    /// <summary>
    /// Give the pool a fresh resource, on any thread. It is this pool's from then on: every <see cref="Return"/> sends it
    /// back here.
    /// </summary>
    /// <exception cref="InvalidOperationException"><paramref name="item"/> is a pool's already.</exception>
    public void Add(T item)
    {
        lock (s_owners)
        {
            if (s_owners.TryGetValue(item, out _))
            {
                throw new InvalidOperationException(
                    $"This {typeof(T).Name} is a RingPool's already: a resource belongs to the pool it was added to.");
            }
            s_owners.Add(item, this);
        }
        ReturnHere(item);
    }

    /// <summary>
    /// Rent a resource from the pool of the reactor the calling thread runs, waiting (without blocking a thread) if none
    /// is idle; the renter goes on on that reactor. Rent on a reactor's thread; the resource can then be handed to any
    /// thread.
    /// </summary>
    /// <exception cref="InvalidOperationException">On a thread that runs no reactor, or whose reactor has no pool of
    /// <typeparamref name="T"/>: a rent never takes another reactor's.</exception>
    /// <exception cref="ObjectDisposedException">The reactor's pool is disposed.</exception>
    public static ValueTask<T> RentAsync()
    {
        Reactor current = Reactor.Current ?? throw new InvalidOperationException(
            $"RingPool<{typeof(T).Name}>.RentAsync on a thread that runs no reactor: rent on a reactor's thread, and hand the resource over.");

        RingPool<T> pool = Of(current) ?? throw new InvalidOperationException(
            $"No RingPool<{typeof(T).Name}> on reactor {current.ShardIndex}: a rent takes the pool of the reactor it runs on, never another's.");

        return pool.RentHere(current);
    }

    /// <summary>
    /// Return a rented resource, from any thread: it goes back to the pool it came from.
    /// </summary>
    /// <exception cref="InvalidOperationException"><paramref name="item"/> is no pool's: give fresh resources to a pool
    /// with <see cref="Add"/>.</exception>
    public static void Return(T item)
    {
        if (!s_owners.TryGetValue(item, out RingPool<T>? owner))
        {
            throw new InvalidOperationException(
                $"This {typeof(T).Name} is no RingPool's: give fresh resources to a pool with Add.");
        }
        owner.ReturnHere(item);
    }

    // The pool of the calling thread's reactor, or null: a thread-static read once looked up.
    private static RingPool<T>? Of(Reactor reactor)
    {
        RingPool<T>? pool = t_current;
        if (pool is not null && pool._reactor == reactor && !Volatile.Read(ref pool._disposed))
        {
            return pool;
        }

        // The first rent on this thread, a thread that ran another reactor before, or a pool since disposed (and
        // perhaps replaced).
        s_pools.TryGetValue(reactor, out pool);
        t_current = pool;
        return pool;
    }

    private ValueTask<T> RentHere(Reactor current)
    {
        TaskCompletionSource<T> waiter;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_idle.TryPop(out T? item))
            {
                return new ValueTask<T>(item);
            }

            waiter = new TaskCompletionSource<T>();   // sync continuations → inline resume
            _waiters.Enqueue(waiter);
        }
        return WaitAsync(waiter.Task, current);
    }

    // The returner may be on any thread: the renter continues on the reactor it rented on.
    private static async ValueTask<T> WaitAsync(Task<T> waiting, Reactor reactor)
    {
        T item = await waiting;
        try
        {
            await new ReactorSwitch(reactor);
        }
        catch
        {
            // The renter's reactor stopped while the item was on its way there: the renter gets the switch's
            // ObjectDisposedException, not the item. Kept here, the item would be neither the renter's nor the pool's,
            // and never disposed; given back, it goes on as any other return does: to the next renter, idle, or
            // disposed with the pool.
            GiveBack(item);
            throw;
        }
        return item;
    }

    // An item a renter on a stopped reactor can't take. Its own Dispose throwing doesn't hide why the renter failed.
    private static void GiveBack(T item)
    {
        try
        {
            Return(item);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[ioxide] IOX-CORE-005 ring pool: disposing a {typeof(T).Name} a renter on a stopped reactor gave back threw: {e.Message}");
        }
    }

    private void ReturnHere(T item)
    {
        TaskCompletionSource<T>? waiter = null;
        lock (_gate)
        {
            if (!_disposed && !_waiters.TryDequeue(out waiter))
            {
                _idle.Push(item);
                return;
            }
        }

        if (waiter is null)
        {
            (item as IDisposable)?.Dispose();   // a disposed pool keeps nothing
            return;
        }

        waiter.SetResult(item);   // outside the lock - runs the renter's continuation
    }

    /// <summary>
    /// Dispose the idle resources, and each one returned from now on; the renters waiting, and any
    /// rent made after, fail with <see cref="ObjectDisposedException"/>. A new pool can then be made for the reactor.
    /// </summary>
    public void Dispose()
    {
        T[] idle;
        TaskCompletionSource<T>[] waiters;
        lock (_gate)
        {
            _disposed = true;
            idle = [.. _idle];
            _idle.Clear();
            waiters = [.. _waiters];
            _waiters.Clear();
        }
        if (t_current == this)
        {
            t_current = null;
        }

        foreach (TaskCompletionSource<T> waiter in waiters)
        {
            waiter.SetException(new ObjectDisposedException(GetType().Name));
        }
        foreach (T item in idle)
        {
            (item as IDisposable)?.Dispose();
        }
    }
}
