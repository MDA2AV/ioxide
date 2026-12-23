using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Keeps a reactor in slow handlers, one after another, each asleep this long: between two of them it runs a pass of its
/// loop, so what comes in waits for up to that long. Each asks for the next itself, by a ring op: posted by another thread, the
/// next can come before the loop finds its queue empty, and no pass runs for seconds, or late, and the reactor is idle.
/// </summary>
public sealed class BusyReactor : IRingCompletion, IDisposable
{
    private readonly Reactor _reactor;
    private readonly int _holdMs;
    private readonly ManualResetEventSlim _ended = new();
    private volatile bool _over;

    public BusyReactor(Reactor reactor, int holdMs)
    {
        (_reactor, _holdMs) = (reactor, holdMs);
        reactor.SubmitTimeout(1, this);
    }

    void IRingCompletion.Complete(int result)
    {
        if (_over || result == -125)   // ECANCELED: the reactor stops
        {
            _ended.Set();
            return;
        }
        Thread.Sleep(_holdMs);
        _reactor.SubmitTimeout(1, this);
    }

    public void Dispose()
    {
        _over = true;
        _ended.Wait(10_000);
    }
}
