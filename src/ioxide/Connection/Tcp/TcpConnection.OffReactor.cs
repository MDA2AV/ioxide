using System.Runtime.CompilerServices;

namespace ioxide;

public sealed partial class TcpConnection
{
    /// <summary>
    /// Runs <paramref name="work"/> on the .NET thread pool and comes back to this connection's reactor with what it
    /// returned, or throws there what it threw. For what would hold the reactor: CPU-heavy work, roughly anything past
    /// a millisecond, such as hashing, compression or a big serialization, or a call that blocks. A handler runs on its
    /// reactor's thread, so such work done inline stalls every connection that reactor serves; run here, the reactor
    /// goes on serving them.
    /// </summary>
    /// <remarks>
    /// <c>await Task.Run(work)</c>, then <c>await new ReactorSwitch(RingHost)</c>, with the work's exception thrown
    /// after the switch. Awaited on the reactor or off it, it ends on the reactor serving the connection, or throws
    /// <see cref="ObjectDisposedException"/> once that reactor has stopped. The work runs where
    /// <see cref="ioxide.Reactor.Current"/> is null. ioxide's own waits, reads, flushes and ring operations, don't hold
    /// the reactor and need none of this.
    /// </remarks>
    public OffReactorRun<T> RunOffReactorAsync<T>(Func<T> work) => new(Task.Run(work), RingHost);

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
        if (ReactorSwitch.Stopped(_host))
        {
            ReactorSwitch.ThrowStopped();
        }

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
        if (ReactorSwitch.Stopped(_host))
        {
            ReactorSwitch.ThrowStopped();
        }

        _work.GetAwaiter().GetResult();
    }

    // Posted as a switch's continuation is, so a reactor that has stopped resumes it on the thread pool, where
    // GetResult throws.
    internal static void ResumeOnReactor(Task work, IRingHost host, Action continuation)
        => work.ConfigureAwait(false).GetAwaiter()
            .UnsafeOnCompleted(() => host.ScheduleOnReactor(ReactorSwitch.Resume, continuation));
}
