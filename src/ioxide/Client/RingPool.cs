namespace ioxide;

/// <summary>
/// A pool of ring-native resources for one reactor (Postgres connections, read buffers). Rent,
/// use, return; when empty, renters queue FIFO. Waiter continuations run synchronously on the
/// returning thread, so an inline return resumes the next handler inline - the no-thread-pool
/// property holds under contention. A return from another thread sends the renter back to the
/// reactor it rented on.
/// </summary>
/// <remarks>
/// A pool is rented on its reactor's thread, or on a thread that runs no reactor; on another reactor's thread
/// <see cref="RentAsync"/> throws. Take it with <see cref="Current"/> where it is rented: with
/// <see cref="TcpOptions.Rebalance"/> a connection can change reactors at a read, and a pool kept from before can be
/// another reactor's by then. A rented resource can be used and returned on any thread.
/// </remarks>
public sealed class RingPool<T> : IDisposable where T : class
{
    // The pool made for this thread's reactor, the last one if it made several of one T; null on any other thread.
    [ThreadStatic]
    private static RingPool<T>? t_current;

    private readonly Reactor _reactor;
    private readonly Stack<T> _idle = new();
    private readonly Queue<TaskCompletionSource<T>> _waiters = new();
    private readonly object _gate = new();
    private bool _disposed;   // under _gate

    /// <summary>
    /// A pool for <paramref name="reactor"/>'s handlers; on that reactor's thread it is <see cref="Current"/> from then
    /// on. Seed it by returning fresh resources to it.
    /// </summary>
    /// <remarks>
    /// Made from the reactor's <c>OnStart</c>, on its thread, as what it registers there is. On another thread it
    /// becomes <see cref="Current"/> once the reactor runs it.
    /// </remarks>
    public RingPool(Reactor reactor)
    {
        _reactor = reactor;
        if (reactor.OnReactorThread)
        {
            t_current = this;
        }
        else
        {
            reactor.ScheduleOnReactor(static state =>
            {
                var pool = (RingPool<T>)state!;
                lock (pool._gate)
                {
                    if (!pool._disposed)
                    {
                        t_current = pool;
                    }
                }
            }, this);
        }
    }

    /// <summary>
    /// The pool made for the reactor the calling thread runs: one thread-static read. Taken where it is rented, it is
    /// always that reactor's pool.
    /// </summary>
    /// <exception cref="InvalidOperationException">On a thread that runs no reactor, or whose reactor has no pool of
    /// <typeparamref name="T"/>, or disposed it.</exception>
    public static RingPool<T> Current => t_current ?? throw new InvalidOperationException(
        $"No RingPool<{typeof(T).Name}> on this thread: Current is the pool made for its reactor, and only on that reactor's thread.");

    /// <summary>
    /// Rent a resource, waiting (without blocking a thread) if none is idle.
    /// </summary>
    /// <exception cref="InvalidOperationException">On another reactor's thread than the pool's: take the pool there
    /// with <see cref="Current"/>.</exception>
    /// <exception cref="ObjectDisposedException">The pool is disposed.</exception>
    public ValueTask<T> RentAsync()
    {
        Reactor? current = Reactor.Current;
        if (current is not null && current != _reactor)
        {
            throw new InvalidOperationException(
                $"A RingPool<{typeof(T).Name}> rented on another reactor than its own: take the pool where it is rented, with RingPool<{typeof(T).Name}>.Current.");
        }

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
    private static async ValueTask<T> WaitAsync(Task<T> waiting, Reactor? reactor)
    {
        T item = await waiting;
        await new ReactorSwitch(reactor);
        return item;
    }

    /// <summary>
    /// Return a resource (also how fresh ones are seeded), on any thread.
    /// </summary>
    public void Return(T item)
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
    /// rent made after, fail with <see cref="ObjectDisposedException"/>.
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
