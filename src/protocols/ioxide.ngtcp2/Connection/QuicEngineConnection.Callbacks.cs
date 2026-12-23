using System.Runtime.InteropServices;
using ioxide;

namespace ioxide.ngtcp2;

/// <summary>Unmanaged callbacks from the shim (reactor thread, inside iq_conn_read /
/// handle_expiry / iq_accept).</summary>
/// <remarks>
/// An exception that reaches one of these aborts the PROCESS, uncatchably, because there are native
/// frames between here and any managed caller - and two of them run user code. So each body is
/// guarded, and a failure marks the connection faulted for teardown once the engine call unwinds:
/// the shim's callback ABI returns void, so there is no telling ngtcp2.
/// </remarks>
public unsafe partial class QuicEngineConnection
{
    private static QuicEngineConnection? From(void* user)
    {
        try
        {
            return (QuicEngineConnection)GCHandle.FromIntPtr((nint)user).Target!;
        }
        catch (Exception)
        {
            // A handle that is gone or was never ours. Nothing to fault, nothing to report to.
            return null;
        }
    }

    /// <summary>
    /// Records a callback failure. It does not rethrow, because the caller is native, and it does
    /// not tear the connection down, because freeing the conn from inside its own callback is a
    /// use-after-free. EndEngineCycle does that once we are out.
    /// </summary>
    private void OnCallbackFault(Exception e, string where)
    {
        // The exception in full here; the deferred reason is only a line in the teardown log.
        Console.Error.WriteLine($"[ioxide.ngtcp2] IOX-NGTCP2-003 {where} threw, connection will be closed: {e}");
        _deferredFault ??= $"{where} threw {e.GetType().Name}";
    }

    [UnmanagedCallersOnly]
    internal static void CbStreamData(void* user, long streamId, byte* data, nuint len, int fin)
    {
        QuicEngineConnection? c = From(user);
        if (c is null) return;

        try { c.OnStreamData(streamId, new ReadOnlySpan<byte>(data, (int)len), fin != 0); }
        catch (Exception e) { c.OnCallbackFault(e, nameof(CbStreamData)); }
    }

    [UnmanagedCallersOnly]
    internal static void CbStreamClose(void* user, long streamId, ulong appError)
    {
        QuicEngineConnection? c = From(user);
        if (c is null) return;

        try
        {
            c.SettleResponse(streamId);
            c.PurgeOutStream(streamId);
            c.ReturnStreamPlace(streamId);
            c.EnqueueLifecycle(streamId, QuicStreamEvent.Closed, appError);
            c.OnStreamClosed(streamId, appError);
        }
        catch (Exception e) { c.OnCallbackFault(e, nameof(CbStreamClose)); }
    }

    [UnmanagedCallersOnly]
    internal static void CbAckedStreamData(void* user, long streamId, ulong offset, ulong datalen)
    {
        QuicEngineConnection? c = From(user);
        if (c is null) return;

        try { c.OnAckedStreamData(streamId, offset, datalen); }
        catch (Exception e) { c.OnCallbackFault(e, nameof(CbAckedStreamData)); }
    }

    [UnmanagedCallersOnly]
    internal static void CbStreamReset(void* user, long streamId, ulong appError)
    {
        QuicEngineConnection? c = From(user);
        if (c is null) return;

        try
        {
            // Behind the peer's FIN it takes nothing back, and an answer may be on its way (RFC 9000 3.2).
            if (!c.ArrivedWhole(streamId))
            {
                c.EnqueueLifecycle(streamId, QuicStreamEvent.Reset, appError);
            }
        }
        catch (Exception e) { c.OnCallbackFault(e, nameof(CbStreamReset)); }
    }

    [UnmanagedCallersOnly]
    internal static void CbHandshakeCompleted(void* user)
    {
        QuicEngineConnection? c = From(user);
        if (c is null) return;

        try
        {
            // Established flips in OnDatagram too; this fires it precisely at the engine's signal.
            if (!c._handshakeDone)
            {
                c.HandshakeCompletedOnce();
            }
        }
        catch (Exception e) { c.OnCallbackFault(e, nameof(CbHandshakeCompleted)); }
    }

    /// <summary>
    /// ngtcp2 moved this connection to a new peer address, and the transport must follow - it owns
    /// the socket, which is the half ngtcp2 cannot do for itself.
    /// </summary>
    [UnmanagedCallersOnly]
    internal static void CbPathChange(void* user, void* remoteAddr, nuint len)
    {
        QuicEngineConnection? c = From(user);
        if (c is null)
        {
            return;
        }

        try
        {
            // Flush FIRST: anything already coalesced in the GSO batch was addressed to the peer
            // address this call is about to change. This is what keeps every batch single-destination.
            c.FlushGso();
            c.UpdatePeerAddress((nint)remoteAddr, (int)len);
        }
        catch (Exception e) { c.OnCallbackFault(e, nameof(CbPathChange)); }
    }

    [UnmanagedCallersOnly]
    internal static void CbNewCid(void* user, byte* cid, nuint len)
    {
        QuicEngineConnection? c = From(user);
        if (c is null) return;

        try { c._reactor.QuicRegisterCid(c, new QuicCid(new ReadOnlySpan<byte>(cid, (int)len))); }
        catch (Exception e) { c.OnCallbackFault(e, nameof(CbNewCid)); }
    }

    [UnmanagedCallersOnly]
    internal static void CbRetireCid(void* user, byte* cid, nuint len)
    {
        QuicEngineConnection? c = From(user);
        if (c is null) return;

        try { c._reactor.QuicUnregisterCid(new QuicCid(new ReadOnlySpan<byte>(cid, (int)len))); }
        catch (Exception e) { c.OnCallbackFault(e, nameof(CbRetireCid)); }
    }

    // The table both engines register. A client leaves out the CID callbacks, as the reactor
    // routes only the CID it connected with, and the path change, as only a server follows its
    // peer to a new address.
    internal static Ngtcp2.Callbacks EngineCallbacks(bool server) => new()
    {
        StructSize           = (nuint)sizeof(Ngtcp2.Callbacks),
        OnStreamData         = &CbStreamData,
        OnStreamClose        = &CbStreamClose,
        OnHandshakeCompleted = &CbHandshakeCompleted,
        OnNewCid             = server ? &CbNewCid : null,
        OnRetireCid          = server ? &CbRetireCid : null,
        OnStreamReset        = &CbStreamReset,
        OnStreamStopSending  = null,   // only ever our own STOP_SENDING: a reset's, which ResetStream reports, or StopReading's
        OnAckedStreamData    = &CbAckedStreamData,
        OnPathChange         = server ? &CbPathChange : null,
    };
}
