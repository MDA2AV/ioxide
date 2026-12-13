namespace ioxide;

// Loop - a pass's slice (ServerConfig.PassSliceMs)
public sealed unsafe partial class Reactor
{
    private readonly int _passSliceMs;            // ServerConfig.PassSliceMs; 0: off
    private long _passDeadlineMs = long.MaxValue; // when this pass's slice runs out, on Native.MonotonicMs

    // A pass's completions from first on, until they are done or the pass outlives its slice between two of them: returns
    // the next one to dispatch. One loop a dispatcher, as the loop had them, so no completion pays for the choice; each
    // after the first a pass's last pays one read of the vDSO clock, and none with the slice off.
    private uint DispatchSharedRingFrom(uint first, uint ready)
    {
        bool sliced = _passSliceMs > 0;
        long deadline = _passDeadlineMs;
        for (uint i = first; i < ready; i++)
        {
            DispatchSharedRing(in _ring.CqeAt(i));
            if (sliced && i + 1 < ready && Native.MonotonicMs >= deadline)
            {
                SliceOver();
                return i + 1;
            }
        }
        return ready;
    }

    private uint DispatchIncrementalFrom(uint first, uint ready)
    {
        bool sliced = _passSliceMs > 0;
        long deadline = _passDeadlineMs;
        for (uint i = first; i < ready; i++)
        {
            DispatchIncremental(in _ring.CqeAt(i));
            if (sliced && i + 1 < ready && Native.MonotonicMs >= deadline)
            {
                SliceOver();
                return i + 1;
            }
        }
        return ready;
    }

    private uint DispatchWeighedFrom(uint first, uint ready)
    {
        bool sliced = _passSliceMs > 0;
        long deadline = _passDeadlineMs;
        for (uint i = first; i < ready; i++)
        {
            DispatchWeighed(in _ring.CqeAt(i));
            if (sliced && i + 1 < ready && Native.MonotonicMs >= deadline)
            {
                SliceOver();
                return i + 1;
            }
        }
        return ready;
    }

    // The pass has outlived its slice: what its completions queued goes to the kernel now, without waiting for anything, the
    // tickers that are due run, and the pass goes on with a slice of its own. Between two completions, never part way
    // through one. Not waiting, the enter runs none of the kernel's deferred work (DEFER_TASKRUN), so it posts no
    // completion and the batch being dispatched stays as it was read; SubmitAndWait counts what an EBUSY left unsent,
    // and the wait that ends the pass sends it.
    private void SliceOver()
    {
        _ring.SubmitAndWait(0);
        NowMs = Native.MonotonicMs;
        RunDueTickers();
        _passDeadlineMs = NowMs + _passSliceMs;
    }
}
