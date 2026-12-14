using System.Runtime.CompilerServices;

namespace ioxide;

public sealed partial class TcpConnection
{
    /// <summary>
    /// Runs <paramref name="work"/> on the .NET thread pool and comes back to this connection's reactor with what it
    /// returned, or throws there what it threw. For work that would hold the reactor, and so every connection it
    /// serves, past a millisecond or so: hashing, compression, a big serialization, a call that blocks.
    /// </summary>
    /// <remarks>
    /// <c>await Task.Run(work)</c>, then <c>await new ReactorSwitch(RingHost)</c>, with the work's exception thrown
    /// after the switch: awaited on the reactor or off it, it ends on the connection's reactor, or throws
    /// <see cref="ObjectDisposedException"/> once that has stopped. ioxide's own waits, reads, flushes and ring
    /// operations don't hold the reactor and need none of this. The work starts off every reactor, but an await in it
    /// on a ring operation resumes on that operation's reactor: do ring I/O before or after the offload, not inside it.
    /// Work that returns a <see cref="ValueTask"/> throws <see cref="ArgumentException"/>, as nothing would await it:
    /// pass <c>async () =&gt; await M()</c>.
    /// </remarks>
    public OffReactorRun<T> RunOffReactorAsync<T>(Func<T> work)
    {
        // Refused rather than taken by an overload: one for Func<ValueTask> would make every async lambda ambiguous.
        if (typeof(T) == typeof(ValueTask)
            || (typeof(T).IsGenericType && typeof(T).GetGenericTypeDefinition() == typeof(ValueTask<>)))
        {
            throw new ArgumentException(
                "The work returns a ValueTask, which nothing would await: pass async () => await M().", nameof(work));
        }

        return new(Task.Run(work), RingHost);
    }

    /// <inheritdoc cref="RunOffReactorAsync{T}(Func{T})"/>
    public OffReactorRun RunOffReactorAsync(Action work) => new(Task.Run(work), RingHost);

    /// <inheritdoc cref="RunOffReactorAsync{T}(Func{T})"/>
    public OffReactorRun<T> RunOffReactorAsync<T>(Func<Task<T>> work) => new(Task.Run(work), RingHost);

    /// <inheritdoc cref="RunOffReactorAsync{T}(Func{T})"/>
    public OffReactorRun RunOffReactorAsync(Func<Task> work) => new(Task.Run(work), RingHost);
}

/// <summary>
/// The awaitable behind <see cref="TcpConnection.RunOffReactorAsync{T}(Func{T})"/>: done only on the connection's
/// reactor, so what follows the await runs there. A task would not do: one done before it is awaited goes on on the
/// thread that awaits it.
/// </summary>
public readonly struct OffReactorRun<T> : ICriticalNotifyCompletion
{
    private readonly Task<T> _work;
    private readonly IRingHost _host;

    internal OffReactorRun(Task<T> work, IRingHost host)
    {
        _work = work;
        _host = host;
    }

    public OffReactorRun<T> GetAwaiter() => this;

    public bool IsCompleted => _work.IsCompleted && _host.OnReactorThread;

    public void OnCompleted(Action continuation) => OffReactorRun.ResumeOnReactor(_work, _host, continuation);

    public void UnsafeOnCompleted(Action continuation) => OffReactorRun.ResumeOnReactor(_work, _host, continuation);

    public T GetResult()
    {
        _ = _work.Exception;   // observed, also when the switch throws in its place
        new ReactorSwitch(_host).GetResult();
        return _work.GetAwaiter().GetResult();
    }
}

/// <summary>
/// The awaitable behind <see cref="TcpConnection.RunOffReactorAsync(Action)"/>: <see cref="OffReactorRun{T}"/> with no
/// result.
/// </summary>
public readonly struct OffReactorRun : ICriticalNotifyCompletion
{
    private readonly Task _work;
    private readonly IRingHost _host;

    internal OffReactorRun(Task work, IRingHost host)
    {
        _work = work;
        _host = host;
    }

    public OffReactorRun GetAwaiter() => this;

    public bool IsCompleted => _work.IsCompleted && _host.OnReactorThread;

    public void OnCompleted(Action continuation) => ResumeOnReactor(_work, _host, continuation);

    public void UnsafeOnCompleted(Action continuation) => ResumeOnReactor(_work, _host, continuation);

    public void GetResult()
    {
        _ = _work.Exception;   // observed, also when the switch throws in its place
        new ReactorSwitch(_host).GetResult();
        _work.GetAwaiter().GetResult();
    }

    internal static void ResumeOnReactor(Task work, IRingHost host, Action continuation)
        => work.ConfigureAwait(false).GetAwaiter()
            .UnsafeOnCompleted(() => new ReactorSwitch(host).UnsafeOnCompleted(continuation));
}
