using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace ioxide.ngtcp2;

/// <summary>
/// How many bidirectional streams the peer may open in all: one more for each that closes. A stream the app still works
/// on closes too when the peer cancels it. Past <see cref="ClosedInUseAllowance"/> of those the number stays as it is
/// until the app is done with one, so the peer waits.
/// </summary>
public unsafe partial class QuicEngineConnection
{
    // A browser that leaves a page cancels what it has open, and asks for the next page at once.
    private const int ClosedInUseAllowance = 100;

    private readonly Dictionary<long, bool> _streamsInUse = [];   // and whether each has closed
    private int _closedInUse;

    /// <inheritdoc />
    public override void SetStreamInUse(long streamId, bool inUse)
    {
        if (_closed)
        {
            return;
        }
        if (inUse)
        {
            _streamsInUse.TryAdd(streamId, false);
            return;
        }
        if (!_streamsInUse.Remove(streamId, out bool closed) || !closed)
        {
            return;   // its close returns the place
        }

        _closedInUse--;
        if (_closedInUse < ClosedInUseAllowance)
        {
            return;   // its close did return it
        }
        Ngtcp2.iq_conn_extend_max_streams_bidi(_conn, 1);

        // Off-cycle nothing would tell the peer, which may have nothing left to send.
        if (!_inEngineCycle)
        {
            FlushConnection();
        }
    }

    // A stream closed, and its place goes back to the peer unless the app still works on it and the allowance is used up.
    private void ReturnStreamPlace(long streamId)
    {
        if (!IsPeerBidi(streamId))
        {
            return;
        }

        ref bool closed = ref CollectionsMarshal.GetValueRefOrNullRef(_streamsInUse, streamId);
        if (!Unsafe.IsNullRef(ref closed))
        {
            closed = true;
            _closedInUse++;
            if (_closedInUse > ClosedInUseAllowance)
            {
                return;
            }
        }
        Ngtcp2.iq_conn_extend_max_streams_bidi(_conn, 1);
    }
}
