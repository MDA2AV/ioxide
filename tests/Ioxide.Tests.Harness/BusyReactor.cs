using System.Diagnostics;
using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Keeps a reactor's thread on a CPU, 5 ms at a time, in between which it runs its loop as ever: accepts, completions and
/// its ticks. What <see cref="TcpOptions.AcceptBalance"/> goes by, without connections of its own to keep it busy.
/// </summary>
public sealed class BusyReactor : IDisposable
{
    private readonly Thread _thread;
    private volatile bool _over;

    public BusyReactor(Reactor reactor)
    {
        _thread = new Thread(() =>
        {
            var done = new ManualResetEventSlim();   // not disposed: a spin posted to a reactor that stopped may still run
            while (!_over)
            {
                done.Reset();
                reactor.ScheduleOnReactor(static state =>
                {
                    long until = Stopwatch.GetTimestamp() + (Stopwatch.Frequency / 200);
                    while (Stopwatch.GetTimestamp() < until)
                    {
                        Thread.SpinWait(20);
                    }
                    ((ManualResetEventSlim)state!).Set();
                }, done);
                if (!done.Wait(5_000))
                {
                    return;   // stopped, or held
                }
            }
        }) { IsBackground = true, Name = $"test-busy-{reactor.ShardIndex}" };
        _thread.Start();
    }

    /// <summary>
    /// Waits until the reactor has read itself at least this busy. On a machine whose CPUs are taken by other things it may
    /// never get there, and the test is skipped rather than failed.
    /// </summary>
    public static void AwaitReading(Reactor reactor, int percent = 90)
    {
        int busiest = 0;
        if (!SpinWait.SpinUntil(() => (busiest = Math.Max(busiest, Volatile.Read(ref CpuPercentOf(reactor)))) >= percent, 10_000))
        {
            throw new SkipException($"reactor {reactor.ShardIndex} read {busiest}% of a CPU at most, short of {percent}%");
        }
    }

    /// <summary>
    /// At the end of a test that expects nothing to be handed on, after its assertions: skipped unless the reactor still
    /// reads busy. A failure stands whatever it reads.
    /// </summary>
    public static void SkipUnlessStill(Reactor reactor, int percent = 50)
    {
        int now = Volatile.Read(ref CpuPercentOf(reactor));
        if (now < percent)
        {
            throw new SkipException($"reactor {reactor.ShardIndex} read {now}% of a CPU by the end, short of {percent}%");
        }
    }

    public void Dispose()
    {
        _over = true;
        _thread.Join(10_000);
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_cpuPercent")]
    private static extern ref int CpuPercentOf(Reactor reactor);
}
