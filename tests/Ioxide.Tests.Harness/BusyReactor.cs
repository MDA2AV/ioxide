using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Keeps a reactor's thread busy, a hold at a time (5 ms unless told), in between which it runs its loop as ever:
/// accepts, completions and its ticks. On a CPU, spinning, or asleep in a handler, off a CPU and out of the loop's wait:
/// busy to <see cref="TcpOptions.AcceptBalance"/> either way, without connections of its own to keep it so.
/// </summary>
public sealed class BusyReactor : IDisposable
{
    private readonly Reactor _reactor;
    private readonly int _holdMs;
    private readonly Thread _thread;
    private volatile bool _over;
    private long _holds;   // done so far, each _holdMs or more

    public BusyReactor(Reactor reactor, bool asleep = false, int holdMs = 5)
    {
        _reactor = reactor;
        _holdMs = holdMs;
        Action<object?> hold = asleep ? SleepFor : SpinFor;
        _thread = new Thread(() =>
        {
            // Not disposed: a hold posted to a reactor that stopped may still run.
            var held = new Hold(new ManualResetEventSlim(), holdMs);
            while (!_over)
            {
                held.Done.Reset();
                reactor.ScheduleOnReactor(hold, held);
                if (!held.Done.Wait(holdMs + 5_000))
                {
                    return;   // stopped, or held
                }
                Interlocked.Increment(ref _holds);
            }
        }) { IsBackground = true, Name = $"test-busy-{reactor.ShardIndex}" };
        _thread.Start();
    }

    private sealed record Hold(ManualResetEventSlim Done, int Ms);

    private static readonly Action<object?> SpinFor = static state =>
    {
        var held = (Hold)state!;
        long until = Stopwatch.GetTimestamp() + (Stopwatch.Frequency * held.Ms / 1000);
        while (Stopwatch.GetTimestamp() < until)
        {
            Thread.SpinWait(20);
        }
        held.Done.Set();
    };

    private static readonly Action<object?> SleepFor = static state =>
    {
        var held = (Hold)state!;
        Thread.Sleep(held.Ms);
        held.Done.Set();
    };

    /// <summary>
    /// Waits until the reactor has read itself at least this busy. Reading how busy it was (LoadReading.BusyTime) and held
    /// out of its loop's wait that much of the time, on a CPU or not, it reads busy however loaded the machine, and reading
    /// less fails the test. On a machine whose CPUs are taken by other things this thread may not keep it held that much,
    /// nor a reactor reading its CPU time get that much of a CPU, and the test is skipped rather than failed.
    /// </summary>
    public void AwaitReading(int percent = 90)
    {
        int busiest = 0;
        long holdsFrom = Volatile.Read(ref _holds), from = Stopwatch.GetTimestamp();
        if (SpinWait.SpinUntil(() => (busiest = Math.Max(busiest, BusyPercentOf(_reactor))) >= percent, 10_000))
        {
            return;
        }
        long heldPercent = (Volatile.Read(ref _holds) - holdsFrom) * _holdMs * 100
            / Math.Max(1, (long)Stopwatch.GetElapsedTime(from).TotalMilliseconds);
        string what = $"reactor {_reactor.ShardIndex} was held {heldPercent}% of the time and read itself {busiest}% busy at most";
        Assert.True(heldPercent < percent || TcpOf(_reactor).AcceptBalance?.Reading != LoadReading.BusyTime, what);
        throw new SkipException($"{what}, short of {percent}%");
    }

    /// <summary>
    /// At the end of a test that expects nothing to be handed on, after its assertions: skipped unless the reactor still
    /// reads busy. A failure stands whatever it reads.
    /// </summary>
    public static void SkipUnlessStill(Reactor reactor, int percent = 50)
    {
        int now = BusyPercentOf(reactor);
        if (now < percent)
        {
            throw new SkipException($"reactor {reactor.ShardIndex} read itself {now}% busy by the end, short of {percent}%");
        }
    }

    public void Dispose()
    {
        _over = true;
        _thread.Join(10_000);
    }

    /// <summary>
    /// How busy the reactor read itself at its last tick, in percent, from its card: a LoadCard, which is internal to
    /// ioxide, so the reactor's field is read by reflection, the card's own through an accessor that names its type. 0 for
    /// a reactor that balances nothing, which has no card and reads nothing.
    /// </summary>
    public static int BusyPercentOf(Reactor reactor)
        => LoadCardField.GetValue(reactor) is { } card ? Volatile.Read(ref BusyPercent(card)) : 0;

    private static readonly FieldInfo LoadCardField = typeof(Reactor).GetField("_loadCard", BindingFlags.NonPublic | BindingFlags.Instance)!;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_tcp")]
    private static extern ref TcpOptions TcpOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "BusyPercent")]
    private static extern ref int BusyPercent([UnsafeAccessorType("ioxide.LoadCard, ioxide")] object card);
}
