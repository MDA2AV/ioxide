namespace ioxide.pg;

/// <summary>
/// N Postgres connections on one reactor's ring, with pipelining. Commands round-robin across the
/// connections and each connection multiplexes many in flight, so the connections stay busy under
/// load instead of one round trip at a time. Broken connections are evicted and replaced. One pool
/// per reactor - create from <c>Reactor.OnStart</c>, and take it in a handler with <see cref="Current"/>.
/// </summary>
/// <remarks>
/// Safe to call from any thread. The pool belongs to its reactor and takes no lock: a query made on
/// another thread moves to the reactor first, and completes there.
/// </remarks>
public sealed class PgPool : IDisposable
{
    // Bound the slow-path wait so a pool that can't reach Postgres fails fast with a clear error
    // instead of parking queries forever; each attempt drives one coalesced connect try.
    private const int MaxConnectAttempts = 10;

    private readonly List<PgConnection> _connections = new();
    private readonly IRingHost _host;
    private readonly PgOptions _options;
    private int _next;
    private int _opening;                          // in-flight connect attempts (coalesces opens)
    private long _reopenAtMs;                       // jittered backoff gate for background replenishment
    private bool _disposed;

    // Slow-path queries waiting for an open attempt to finish, one completion each: a task awaited by several
    // resumes only the first inline and sends the rest through the thread pool.
    private readonly List<TaskCompletionSource> _openWaiters = [];

    private PgPool(IRingHost host, PgOptions options)
    {
        _host = host;
        _options = options;
    }

    // The pool started on this thread's reactor, the last one if it started several; null on any other thread.
    [ThreadStatic]
    private static PgPool? t_current;

    /// <summary>
    /// The pool started on the reactor the calling thread runs: one thread-static read, where
    /// <c>Reactor.Current.GetService&lt;PgPool&gt;()</c> also looks it up among the reactor's services. Taken where it
    /// is used, it is always that reactor's pool.
    /// </summary>
    /// <exception cref="InvalidOperationException">On a thread that runs no reactor, or whose reactor started no pool or
    /// disposed it.</exception>
    public static PgPool Current => t_current ?? throw new InvalidOperationException(
        "No PgPool on this thread: Current is the pool its reactor started (PgPool.Start, from OnStart), and only on that reactor's thread.");

    /// <summary>
    /// Open <see cref="PgOptions.PoolSize"/> connections and register the pool as a service; on the reactor's thread it
    /// is <see cref="Current"/> from then on.
    /// </summary>
    /// <remarks>
    /// Called from the reactor's <c>OnStart</c>, on its thread, as what it registers there (a service, a ticker, a
    /// stopper) is. On another thread only before the reactor runs: the pool becomes <see cref="Current"/> once it does.
    /// </remarks>
    public static PgPool Start(Reactor reactor, PgOptions options)
    {
        var pool = new PgPool(reactor, options);
        for (int i = 0; i < options.PoolSize; i++)
        {
            pool.StartOpen();
        }
        reactor.AddService(pool);
        reactor.AddTicker(pool.Sweep);   // per-command timeout sweep + background replenishment
        reactor.AddStopper(pool.Dispose);
        if (reactor.OnReactorThread)
        {
            t_current = pool;
        }
        else
        {
            reactor.ScheduleOnReactor(static state =>
            {
                var pool = (PgPool)state!;
                if (!pool._disposed)
                {
                    t_current = pool;
                }
            }, pool);
        }
        return pool;
    }

    // Begin one connect attempt; OpenOneAsync clears the in-flight count and wakes waiters when done.
    private void StartOpen()
    {
        _opening++;
        _ = OpenOneAsync();
    }

    private async Task OpenOneAsync()
    {
        try
        {
            PgConnection connection = await PgConnection.ConnectAsync(_host, _options);
            if (_disposed)
            {
                connection.Dispose();
                return;
            }
            _connections.Add(connection);
            _reopenAtMs = 0;   // healthy - allow immediate replenishment
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[pg] IOX-PG-001 connect to {_options.Host}:{_options.Port} failed: {e.Message}");
            _reopenAtMs = Native.MonotonicMs + BackoffMs();   // jittered backoff before the next attempt
        }
        finally
        {
            _opening--;
            // Whether the attempt succeeded or failed, so a run of failures surfaces as a fast error
            // instead of a permanent hang.
            WakeOpenWaiters();
        }
    }

    // All are taken out before any is woken, so one that waits again waits for the next attempt.
    private void WakeOpenWaiters()
    {
        TaskCompletionSource[] waiters = [.. _openWaiters];
        _openWaiters.Clear();
        foreach (TaskCompletionSource waiter in waiters)
        {
            waiter.TrySetResult();
        }
    }

    /// <summary>Live connections (for diagnostics).</summary>
    public int ConnectionCount => _connections.Count;

    /// <summary>Run one simple query on the next connection (pipelined).</summary>
    public ValueTask<PgResult> QueryAsync(string sql)
    {
        PgConnection? c = Pick();
        return c != null ? c.QueryAsync(sql) : QuerySlowAsync(sql);
    }

    /// <summary>Run one simple query, streaming rows through <paramref name="onRow"/> (pipelined).</summary>
    public ValueTask<int> QueryRowsAsync(string sql, PgRowHandler onRow)
    {
        PgConnection? c = Pick();
        return c != null ? c.QueryRowsAsync(sql, onRow) : QueryRowsSlowAsync(sql, onRow);
    }

    /// <summary>Run a prepared parameterized query on the next connection (pipelined).</summary>
    public ValueTask<PgResult> QueryAsync(string sql, ReadOnlySpan<PgParam> args)
    {
        PgConnection? c = Pick();
        // Slow path is startup (no connection open yet) or a call from off the reactor; copying the
        // params to the heap there is fine, and keeps the span off the async state machine.
        return c != null ? c.QueryAsync(sql, args) : QuerySlowAsync(sql, args.ToArray());
    }

    /// <summary>Run a prepared parameterized query, streaming rows through <paramref name="onRow"/>. Read the count from the result.</summary>
    public ValueTask<PgResult> QueryAsync(string sql, ReadOnlySpan<PgParam> args, PgRowHandler onRow)
    {
        PgConnection? c = Pick();
        return c != null ? c.QueryAsync(sql, args, onRow) : QueryRowsSlowAsync(sql, args.ToArray(), onRow);
    }

    private async ValueTask<PgResult> QuerySlowAsync(string sql)
        => await (await WaitForConnectionAsync()).QueryAsync(sql);

    private async ValueTask<int> QueryRowsSlowAsync(string sql, PgRowHandler onRow)
        => await (await WaitForConnectionAsync()).QueryRowsAsync(sql, onRow);

    private async ValueTask<PgResult> QuerySlowAsync(string sql, PgParam[] args)
        => await (await WaitForConnectionAsync()).QueryAsync(sql, args);

    private async ValueTask<PgResult> QueryRowsSlowAsync(string sql, PgParam[] args, PgRowHandler onRow)
        => await (await WaitForConnectionAsync()).QueryAsync(sql, args, onRow);

    // Round-robin over healthy connections; evict and replace any found broken. Off the reactor there is
    // none to give: the pool is the reactor's, and the slow path starts by moving there.
    private PgConnection? Pick()
    {
        if (!_host.OnReactorThread)
        {
            return null;
        }

        while (_connections.Count > 0)
        {
            int index = (_next++ & 0x7fffffff) % _connections.Count;
            PgConnection c = _connections[index];
            if (!c.IsBroken)
            {
                return c;
            }
            _connections.RemoveAt(index);
            c.Dispose();
            StartOpen();
        }
        return null;
    }

    // No live connection (cold start, or every connection broke). Drive coalesced connect attempts
    // and wait for one to finish; fail fast after MaxConnectAttempts so queries never hang.
    private async ValueTask<PgConnection> WaitForConnectionAsync()
    {
        await new ReactorSwitch(_host);
        for (int attempt = 1; ; attempt++)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            PgConnection? c = Pick();
            if (c != null)
            {
                return c;
            }

            if (attempt > MaxConnectAttempts)
            {
                throw new PgException(
                    $"pg pool: no connection to {_options.Host}:{_options.Port} after {MaxConnectAttempts} attempts");
            }

            var opened = new TaskCompletionSource();
            _openWaiters.Add(opened);
            if (_opening == 0)
            {
                StartOpen();   // nothing live and nothing opening - kick one off
            }
            await opened.Task;
            await ReactorSwitch.Yield(_host);   // out of the open's completion, still on the reactor
        }
    }

    // Reactor-thread ticker (~250 ms): time out stuck connections and replenish toward PoolSize.
    private void Sweep()
    {
        if (_disposed)
        {
            return;   // AddTicker has no removal
        }

        long now = Native.MonotonicMs;

        int timeoutMs = _options.CommandTimeoutMs;
        if (timeoutMs > 0)
        {
            for (int i = _connections.Count - 1; i >= 0; i--)
            {
                PgConnection c = _connections[i];
                if (c.CheckTimeout(now, timeoutMs, _options.Host, _options.Port))
                {
                    // Its failed waiters resumed inline, and a Pick of theirs may have removed it or others.
                    _connections.Remove(c);
                    c.Dispose();   // shuts the socket down - unsticks the connection's stuck send/recv loops
                    i = Math.Min(i, _connections.Count);
                }
            }
        }

        // Background replenishment toward PoolSize, gated by a jittered backoff so a recovering
        // server isn't hammered by every reactor at once.
        if (_connections.Count < _options.PoolSize && _opening == 0 && now >= _reopenAtMs)
        {
            StartOpen();
        }
    }

    private static int BackoffMs() => 200 + Random.Shared.Next(400);   // jittered ~200-600 ms

    /// <summary>
    /// Close the connections and stop replenishing: queries in flight fail with the connection, and those
    /// waiting for one, and any made after, with <see cref="ObjectDisposedException"/>. Called from another
    /// thread, it is queued to the reactor and returns. A pool from <see cref="Start"/> is disposed by its
    /// reactor's stop.
    /// </summary>
    public void Dispose()
    {
        // The connections and the waiters are the reactor's.
        if (!_host.OnReactorThread)
        {
            _host.ScheduleOnReactor(static pool => ((PgPool)pool!).Dispose(), this);
            return;
        }

        _disposed = true;
        if (t_current == this)
        {
            t_current = null;
        }
        foreach (PgConnection connection in _connections)
        {
            connection.Dispose();
        }
        _connections.Clear();
        WakeOpenWaiters();   // each fails at the disposed check
    }
}
