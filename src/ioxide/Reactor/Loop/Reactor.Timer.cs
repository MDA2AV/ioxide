using System.Diagnostics;

namespace ioxide;

public sealed unsafe partial class Reactor
{
    // Registered tickers (per-command timeout sweeps, pool replenishment), run by the loop every
    // TickMs. No timer of their own: the loop's wait is bounded by the next run.
    private long _nextTickMs;
    private readonly List<Action> _tickers = [];

    /// <summary>
    /// The ticker's interval: the granularity of every sweep.
    /// </summary>
    public const int TickMs = 250;

    /// <summary>
    /// Register a callback invoked on the reactor thread every timer interval (~250 ms). Call from
    /// <c>OnStart</c>. Pools use it to sweep per-command timeouts and replenish connections.
    /// </summary>
    public void AddTicker(Action ticker) => _tickers.Add(ticker);

    // The first run is one interval after the loop starts.
    private void StartTicker()
    {
        NowMs = Native.MonotonicMs;
        _nextTickMs = NowMs + TickMs;
    }

    // Checked on every pass, not left to the wait running out: a busy reactor's wait never does.
    private void RunDueTickers()
    {
        if (NowMs < _nextTickMs)
        {
            return;
        }
        _nextTickMs = NowMs + TickMs;

        for (int i = 0; i < _tickers.Count; i++)
        {
            Action ticker = _tickers[i];
            if (ReferenceEquals(ticker, _passTicker))
            {
                if (NowMs < _passTickDueMs)
                {
                    continue;   // it ran within the pass, on its own turn (Reactor.Loop.Slice.cs)
                }
                _passTickDueMs = NowMs + TickMs;
            }
            try
            {
                ticker();
            }
            catch (Exception e)
            {
                Console.Error.WriteLine($"[r{_id}] IOX-CORE-003 ticker faulted: {e.Message}");
            }
        }
    }

    // The loop's wait, bounded by the next ticker run and the earliest engine deadline.
    private int WaitForCompletions()
    {
        // No QUIC connections left: the tracked deadline is the last one's leftover.
        long quicDue = _quicConnSet.Count == 0 ? long.MaxValue : _quicNextTimeoutMs;
        long wakeAt = Math.Min(_nextTickMs, quicDue);

        // Not NowMs: that was read before this pass's work, and the wait would oversleep by all of it.
        long now = Native.MonotonicMs;

        // A connection whose move waits for it to be idle has no recv to wake the loop, and its handler can get to wait in
        // a read on another thread: looked at again in a millisecond.
        if (_leaving.Count > 0)
        {
            wakeAt = Math.Min(wakeAt, now);
        }
        bool measuring = _measuring;   // over the tick before a look of TcpOptions.Rebalance
        if (measuring)
        {
            _worked += Stopwatch.GetTimestamp() - _passFrom;   // this pass, past the last wait
        }

        // +1: the ms clock can read just short of the deadline when the kernel's timer wakes us.
        int rc = _ring.SubmitAndWait(1, Math.Max(0, wakeAt - now) + 1);
        if (measuring)
        {
            _passFrom = Stopwatch.GetTimestamp();
        }
        return rc;
    }
}
