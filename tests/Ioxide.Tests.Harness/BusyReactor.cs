using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Keeps a reactor in slow handlers, one after another, each asleep this long: between two of them it runs a pass of its
/// loop, so what comes in waits for up to that long.
/// </summary>
public sealed class BusyReactor : IDisposable
{
    private readonly Thread _thread;
    private volatile bool _over;

    public BusyReactor(Reactor reactor, int holdMs)
    {
        _thread = new Thread(() =>
        {
            // Not disposed: a hold posted to a reactor that stopped may still run.
            var done = new ManualResetEventSlim();
            while (!_over)
            {
                done.Reset();
                reactor.ScheduleOnReactor(_ =>
                {
                    Thread.Sleep(holdMs);
                    done.Set();
                }, null);
                if (!done.Wait(holdMs + 5_000))
                {
                    return;   // stopped, or held
                }
            }
        }) { IsBackground = true, Name = $"test-busy-{reactor.ShardIndex}" };
        _thread.Start();
    }

    public void Dispose()
    {
        _over = true;
        _thread.Join(10_000);
    }
}
