using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace ioxide.ngtcp2;

/// <summary>
/// How many bidirectional streams the peer may open in all: one more for each that closes, once the app is done with it.
/// A stream the peer cancels closes while the app may still work on it, and the peer waits until the app is done.
/// </summary>
public unsafe partial class QuicEngineConnection
{
    private readonly Dictionary<long, bool> _streamsInUse = [];   // and whether each has closed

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
        Ngtcp2.iq_conn_extend_max_streams_bidi(_conn, 1);

        // Off-cycle nothing would tell the peer, which may have nothing left to send.
        if (!_inEngineCycle)
        {
            FlushConnection();
        }
    }

    // A stream closed, and its place goes back to the peer: now, or once the app is done with it.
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
            return;
        }
        Ngtcp2.iq_conn_extend_max_streams_bidi(_conn, 1);
    }
}
