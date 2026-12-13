namespace ioxide;

// Loop - a pass's slice (ServerConfig.PassSliceMs)
public sealed unsafe partial class Reactor
{
    private readonly int _passSliceMs;   // ServerConfig.PassSliceMs; 0: off

    // When this pass, or its slice since the last SliceOver, began, on Native.MonotonicMs: 0 between passes. Written by
    // the reactor, read by PassWatch.
    private long _passSince;

    // The _passSince PassWatch found a slice old: set by PassWatch, cleared by the reactor. A flag for an earlier pass
    // (set after that pass ended) names another start, and is dropped.
    private long _sliceDueFor;

    // The rebalancer's tick (TcpOptions.Rebalance), the one ticker a pass runs between two of its completions, as it comes
    // due: the rebalancer's own reading is the busiest reactor's, whose passes are the long ones. Every other ticker waits
    // for the pass to end: a timeout sweep run between two completions could judge a connection idle whose data is in the
    // same batch, not yet dispatched. The same delegate is among the tickers: RunDueTickers knows it by reference.
    private Action? _passTicker;

    // When _passTicker is next due, within a pass or at its end: a turn of its own, so that running it within a pass takes
    // none from the other tickers, which a pass that keeps outliving the tick would otherwise starve.
    private long _passTickDueMs;

    // PassWatch, every millisecond: a pass that began a slice or more ago is flagged.
    internal void WatchPass(long nowMs)
    {
        long since = Volatile.Read(ref _passSince);
        if (since != 0 && nowMs - since >= _passSliceMs)
        {
            Volatile.Write(ref _sliceDueFor, since);
        }
    }

    // A pass begins: what PassWatch flagged for an earlier one goes, and the slice starts.
    private void BeginPass()
    {
        if (_passSliceMs > 0)
        {
            Volatile.Write(ref _sliceDueFor, 0);
            Volatile.Write(ref _passSince, NowMs);
        }
    }

    // A pass ends: nothing for PassWatch to look at until the next.
    private void EndPass()
    {
        if (_passSliceMs > 0)
        {
            Volatile.Write(ref _passSince, 0);
        }
    }

    // A pass's completions from first on, until they are done or the pass outlives its slice between two of them: returns
    // the next one to dispatch. One loop a dispatcher, as the loop had them, so no completion pays for the choice; each
    // after the first but a pass's last pays one load of _sliceDueFor, which is 0 with the slice off.
    private uint DispatchSharedRingFrom(uint first, uint ready)
    {
        for (uint i = first; i < ready; i++)
        {
            DispatchSharedRing(in _ring.CqeAt(i));
            if (Volatile.Read(ref _sliceDueFor) != 0 && i + 1 < ready && SliceOver())
            {
                return i + 1;
            }
        }
        return ready;
    }

    private uint DispatchIncrementalFrom(uint first, uint ready)
    {
        for (uint i = first; i < ready; i++)
        {
            DispatchIncremental(in _ring.CqeAt(i));
            if (Volatile.Read(ref _sliceDueFor) != 0 && i + 1 < ready && SliceOver())
            {
                return i + 1;
            }
        }
        return ready;
    }

    private uint DispatchWeighedFrom(uint first, uint ready)
    {
        for (uint i = first; i < ready; i++)
        {
            DispatchWeighed(in _ring.CqeAt(i));
            if (Volatile.Read(ref _sliceDueFor) != 0 && i + 1 < ready && SliceOver())
            {
                return i + 1;
            }
        }
        return ready;
    }

    // The pass has outlived its slice: the rebalancer's tick runs if it is due, then what the pass's completions and the
    // tick queued goes to the kernel, without waiting for anything, before the next completion runs. Then the pass goes on
    // with a slice of its own. Between two completions, never part way through one. False for a flag PassWatch set for an
    // earlier pass, which is dropped.
    //
    // Not waiting (no GETEVENTS), the enter runs none of the kernel's deferred work, but what it submits can complete as
    // it is issued - a send with room, a recv or an accept with something there - and post completions then. They land
    // past the batch being dispatched, which ends at the ready count read before it, and the next pass takes them.
    // SubmitAndWait counts from the kernel's head, so what an EBUSY left unsent goes with the wait that ends the pass.
    private bool SliceOver()
    {
        long since = Volatile.Read(ref _passSince);
        if (Volatile.Read(ref _sliceDueFor) != since)
        {
            Volatile.Write(ref _sliceDueFor, 0);
            return false;
        }

        NowMs = Native.MonotonicMs;
        if (_passTicker is not null && NowMs >= _passTickDueMs)
        {
            _passTickDueMs = NowMs + TickMs;   // its own turn: the other tickers keep theirs, at the pass's end
            try
            {
                _passTicker();
            }
            catch (Exception e)
            {
                Console.Error.WriteLine($"[r{_id}] IOX-CORE-003 ticker faulted: {e.Message}");
            }
        }
        _ring.SubmitAndWait(0);

        Volatile.Write(ref _sliceDueFor, 0);
        Volatile.Write(ref _passSince, NowMs);
        return true;
    }
}
