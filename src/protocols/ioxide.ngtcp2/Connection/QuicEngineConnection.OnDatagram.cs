namespace ioxide.ngtcp2;

/// <summary>Ingress: datagrams routed by the transport are fed to ngtcp2 here.</summary>
public unsafe partial class QuicEngineConnection
{
    /// <summary>Kept for callers that have no address to give - feeds ngtcp2 the path it already has.</summary>
    public override void OnDatagram(ReadOnlySpan<byte> payload, byte tos)
        => OnDatagram(payload, tos, 0, 0);

    public override void OnDatagram(ReadOnlySpan<byte> payload, byte tos, nint peerAddr, int peerAddrLen)
    {
        if (_closed)
        {
            return;
        }
        _inEngineCycle = true;
        try
        {
            OnDatagramCore(payload, tos, peerAddr, peerAddrLen);
        }
        finally
        {
            EndEngineCycle();
        }
    }

    private void OnDatagramCore(ReadOnlySpan<byte> payload, byte tos, nint peerAddr, int peerAddrLen)
    {
        // One call = one wire datagram: the transport pre-splits GRO trains before demux.
        int rv;

        // TODO: can we get the byte* without a fixed
        fixed (byte* p = payload)
        {
            // The address this datagram really came from. ngtcp2 compares it against the path in
            // force and, when they differ, runs its own migration: PATH_CHALLENGE, with the
            // anti-amplification limit on the new path until it is validated. Zero means the
            // caller had none, and the path it already holds is used.
            rv = Ngtcp2.iq_conn_read(_conn, (void*)peerAddr, (nuint)peerAddrLen,
                p, (nuint)payload.Length, tos, NowNs());
        }
        if (rv == Ngtcp2.NGTCP2_ERR_RETRY)
        {
            // A ClientHello in two packets whose second came first: ngtcp2 keeps it only for a client with a token.
            if (_countedIn is not null)
            {
                _countedIn.AskedOutOfOrder = new QuicCid(payload.Slice(6, payload[5]));
            }
            Teardown(WriteRetry(payload, peerAddr, peerAddrLen));
            return;
        }
        if (rv != 0)
        {
            CloseFromEngine(rv);
            return;
        }
        if (!_handshakeDone && Ngtcp2.iq_conn_is_established(_conn) != 0)
        {
            HandshakeCompletedOnce();
        }

        SignalSendCapacity();
        FireRecv();
        FireHandshakeSignal();
    }

    // The Retry that answers the datagram just read, into _sendBuf: its length, or 0 when there is none.
    private int WriteRetry(ReadOnlySpan<byte> payload, nint peerAddr, int peerAddrLen)
        => peerAddr == 0
            ? 0
            : Math.Max(0, _engine!.CheckInitial(_reactor, payload, peerAddr, peerAddrLen, requireToken: true, _sendBuf));
}
