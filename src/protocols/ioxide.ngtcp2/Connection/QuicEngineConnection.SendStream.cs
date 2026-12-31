using System.Runtime.InteropServices;

namespace ioxide.ngtcp2;

/// <summary>Application send surface: per-stream retention chunks (ngtcp2 retains pointers
/// until acked), the pump that feeds them to the engine, and ack-driven reclamation.</summary>
public unsafe partial class QuicEngineConnection
{
    // --- application-facing send --------------------------------------------------------------

    // Outgoing stream bytes, copied into native chunks that stay alive until ngtcp2 ACKNOWLEDGES
    // them: it retains pointers into the caller's buffers for retransmission, so a reused managed
    // buffer is a use-after-free the first time a loss forces a retransmit. The chunk chain doubles
    // as the never-drop backlog: unsent tail bytes are replayed from FlushEgress as the window opens.
    private sealed class OutStream
    {
        public readonly Queue<(nint Ptr, int Len)> Chunks = new();
        public long Base;      // freed (acked) up to this stream offset - first retained byte
        public long Sent;      // handed to the engine up to this offset
        public long End;       // queued up to this offset
        public bool Fin;       // fin follows the last queued byte
        public bool FinSent;
        public bool AnswersWhole;   // the peer's fin was in when ours was queued
        public bool Dead;      // reset/refused: stop feeding; chunks freed at stream close
        public bool Pending;   // in the replay list

        public void Reset()
        {
            Base = Sent = End = 0;
            Fin = FinSent = AnswersWhole = Dead = Pending = false;
        }
    }

    private readonly Dictionary<long, OutStream> _outStreams = new();

    // Closed streams' send state, for the next stream that sends; capped, so a burst leaves little on an idle connection.
    private readonly Stack<OutStream> _outStreamPool = new();
    private const int MaxPooledStreams = 32;
    private const int MaxPooledChunks = 64;   // slots a pooled queue keeps
    private readonly List<long> _outPending = [];
    private long _outRetained;

    // Send-retention high-water (retained = sent-but-unacked + unsent, across all streams). A
    // cooperative producer checks CanQueueSend and pauses here, so a response of any size streams
    // through in ~this much memory.
    private long _maxSendRetention;

    // Hard backstop: a producer that ignores CanQueueSend and keeps pushing gets closed rather than
    // buffered without bound.
    private long _outRetainedCeiling;

    // Both from the reactor's QuicOptions. The floor: the pump overshoots the high-water by at most
    // one egress chunk (16 KiB), so a cap below that would wedge a response mid-flight.
    private void TakeSendRetention(Reactor reactor)
    {
        _maxSendRetention = Math.Max(reactor.QuicSendRetentionBytes, 256L << 10);
        _outRetainedCeiling = Math.Max(reactor.QuicSendRetentionCeilingBytes, _maxSendRetention);
    }

    /// <summary>False once retained send data reaches the high-water: pause queueing more and let
    /// acks drain it (the egress pump re-runs on every inbound datagram).</summary>
    public override bool CanQueueSend => !_closed && _outRetained < _maxSendRetention;

    // Set when a producer filled retention to the high-water; SignalSendCapacity fires the resume
    // callback and clears it once acks bring retention back down.
    private bool _sendAtCapacity;

    /// <summary>Queue bytes on a stream and flush. streamId must come from a delivered item or
    /// <see cref="OpenUniStream"/>. fin closes the send side. Never discards: bytes are retained
    /// until the peer acknowledges them (retransmission reads from this copy) and what the engine
    /// can't take now is replayed as the window opens.</summary>
    public override void SendStream(long streamId, ReadOnlySpan<byte> data, bool fin)
    {
        if (_closed)
        {
            return;
        }

        bool answersWhole = false;
        if (fin)
        {
            answersWhole = SettleResponse(streamId);
            if (!_inEngineCycle)
            {
                ApplyKeepAlive();
            }
        }

        if (!_outStreams.TryGetValue(streamId, out OutStream? os))
        {
            os = _outStreamPool.TryPop(out OutStream? pooled) ? pooled : new OutStream();
            _outStreams[streamId] = os;
        }
        if (os.Dead || (os.Fin && !fin && data.Length > 0))
        {
            return;   // refused or already finished - nowhere for more bytes to go
        }

        if (data.Length > 0)
        {
            void* chunk = NativeMemory.Alloc((nuint)data.Length);
            data.CopyTo(new Span<byte>(chunk, data.Length));
            os.Chunks.Enqueue(((nint)chunk, data.Length));
            os.End += data.Length;
            _outRetained += data.Length;
        }
        os.Fin |= fin;
        os.AnswersWhole |= answersWhole;

        if (_outRetained >= _maxSendRetention)
        {
            _sendAtCapacity = true;   // arms the resume, which SignalSendCapacity fires
        }

        if (_outRetained > _outRetainedCeiling)
        {
            Console.Error.WriteLine("[ioxide.ngtcp2] IOX-NGTCP2-001 send retention backstop exceeded (producer ignored backpressure); closing connection.");

            // What the cycle queued before the flood goes out ahead of the close, as it would have
            // had it been packetized on the spot.
            if (_inEngineCycle)
            {
                FlushEgress();
                if (_closed)
                {
                    return;
                }
            }

            // Through Teardown, so the peer hears INTERNAL_ERROR rather than waiting out a timeout.
            Teardown(WriteTransportFarewell(Ngtcp2.NGTCP2_ERR_INTERNAL));
            return;
        }

        // Inside an engine cycle nothing reaches the wire before the cycle ends, so the stream is
        // packetized then, together with whatever else the cycle gives it.
        if (!_inEngineCycle)
        {
            PumpOut(streamId, os);
            if (_closed)
            {
                return;
            }
            FlushConnection();
        }
        if (!OutDone(os) && !os.Pending)
        {
            os.Pending = true;
            _outPending.Add(streamId);
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="applicationErrorCode"/> is past 2^62 - 1, the most QUIC can carry.</exception>
    public override void ResetStream(long streamId, ulong applicationErrorCode)
    {
        // Ahead of everything, so a refused reset leaves the stream as it was.
        ArgumentOutOfRangeException.ThrowIfGreaterThan(applicationErrorCode, Ngtcp2.NGTCP2_MAX_VARINT);
        if (_closed)
        {
            return;
        }

        SettleResponse(streamId);
        if (!_inEngineCycle)
        {
            ApplyKeepAlive();
        }
        MarkOutStreamDead(streamId);
        Ngtcp2.iq_conn_shutdown_stream(_conn, streamId, applicationErrorCode);

        // Reported here, not by the STOP_SENDING ngtcp2 writes for it: StopReading writes one too, and ends no response.
        EnqueueLifecycle(streamId, QuicStreamEvent.StopSending, applicationErrorCode);
        FlushConnection();
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="applicationErrorCode"/> is past 2^62 - 1, the most QUIC can carry.</exception>
    public override void StopReading(long streamId, ulong applicationErrorCode)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(applicationErrorCode, Ngtcp2.NGTCP2_MAX_VARINT);
        if (_closed)
        {
            return;
        }

        int result = Ngtcp2.iq_conn_shutdown_stream_read(_conn, streamId, applicationErrorCode);
        if (result != 0)
        {
            CloseFromEngine(result);
            return;
        }

        // Off-cycle nothing sends it before the peer's next packet; in a cycle its end does.
        if (!_inEngineCycle)
        {
            FlushConnection();
        }
    }

    /// <summary>Open a server-initiated unidirectional stream (H3 control / QPACK); id, or negative.</summary>
    public override long OpenUniStream()
    {
        if (_closed)
        {
            return -1;
        }
        return Ngtcp2.iq_conn_open_uni(_conn);
    }

    /// <inheritdoc />
    public override bool SetStreamInUse(long streamId, bool inUse)
    {
        if (_closed)
        {
            return false;
        }
        if (Ngtcp2.iq_conn_set_stream_in_use(_conn, streamId, inUse ? 1 : 0) == 0)
        {
            return true;
        }

        // Its place just went back to the peer, which nothing would tell off-cycle: the peer may have nothing left to send.
        if (!inUse && !_inEngineCycle)
        {
            FlushConnection();
        }
        return false;
    }

    /// <summary>Stop auto-crediting this stream's receive window; the app credits via
    /// <see cref="ConsumeStreamData"/> as it consumes (the streaming-body backpressure seam). Once the
    /// stream has started: on one whose first byte is still to come it does nothing.</summary>
    public override void SetStreamPaced(long streamId, bool paced)
    {
        if (!_closed)
        {
            Ngtcp2.iq_conn_set_stream_paced(_conn, streamId, paced ? 1 : 0);
        }
    }

    /// <summary>Open the peer's window (stream + connection) for consumed paced-stream bytes.</summary>
    public override void ConsumeStreamData(long streamId, long bytes)
    {
        if (!_closed && bytes > 0)
        {
            Ngtcp2.iq_conn_consume(_conn, streamId, (ulong)bytes);

            // Off-cycle (a handler resumed by a timer, not a datagram) nothing sends this credit before the peer's next packet.
            if (!_inEngineCycle)
            {
                FlushConnection();
            }
        }
    }

    private static bool OutDone(OutStream os)
        => os.Dead || (os.Sent == os.End && (!os.Fin || os.FinSent));

    private void ReplayOut()
    {
        if (_outPending.Count == 0)
        {
            return;
        }
        int keep = 0;
        for (int i = 0; i < _outPending.Count; i++)
        {
            long sid = _outPending[i];
            if (_closed || !_outStreams.TryGetValue(sid, out OutStream? os))
            {
                continue;   // conn or stream torn down meanwhile
            }
            PumpOut(sid, os);
            if (!_closed && !OutDone(os))
            {
                _outPending[keep++] = sid;
            }
            else
            {
                os.Pending = false;
            }
        }

        // PumpOut can end the connection (a fatal engine error tears down), and Destroy clears
        // _outPending - so Count is 0 while keep still counts survivors, and RemoveRange would
        // throw on a negative count.
        if (_closed)
        {
            return;
        }

        _outPending.RemoveRange(keep, _outPending.Count - keep);
    }

    // Chunks handed to one write. A packet carries one STREAM frame, and the frame can span them.
    private const int MaxWriteChunks = 8;

    // Feed one stream's unsent bytes (pointers into the retained chunks - stable until acked) into
    // the engine, sending each produced datagram, until done or the engine can't take more.
    private void PumpOut(long sid, OutStream os)
    {
        Ngtcp2.Vec* chunks = stackalloc Ngtcp2.Vec[MaxWriteChunks];
        while (!_closed && !OutDone(os))
        {
            // The unsent bytes, from the first one on, as they lie in the chunk chain.
            int count = 0;
            long len = 0;
            if (os.Sent < os.End)
            {
                long skip = os.Sent - os.Base;
                foreach ((nint p, int l) in os.Chunks)
                {
                    if (skip >= l)
                    {
                        skip -= l;
                        continue;
                    }
                    chunks[count++] = new Ngtcp2.Vec((byte*)p + skip, (nuint)(l - skip));
                    len += l - skip;
                    skip = 0;
                    if (count == MaxWriteChunks)
                    {
                        break;
                    }
                }
            }
            bool fin = os.Fin && os.Sent + len == os.End;

            long consumed;
            nint n;
            fixed (byte* dest = _sendBuf)
            {
                n = Ngtcp2.iq_conn_writev(_conn, dest, (nuint)_sendBuf.Length,
                    sid, count > 0 ? chunks : null, (nuint)count, fin ? 1 : 0, &consumed, NowNs());
            }

            int code = (int)n;
            if (code < 0)
            {
                if (code == Ngtcp2.NGTCP2_ERR_STREAM_SHUT_WR)
                {
                    os.Dead = true;   // write side closed - chunks are freed at stream close
                    OnSendRefused?.Invoke(sid);
                    return;
                }
                if (code == Ngtcp2.NGTCP2_ERR_STREAM_NOT_FOUND)
                {
                    // Already closed: stream_close has fired, so nothing else will free these chunks.
                    PurgeOutStream(sid);
                    return;
                }
                if (code == Ngtcp2.NGTCP2_ERR_STREAM_DATA_BLOCKED)
                {
                    return;           // stream-level flow control - retry on a later flush
                }
                CloseFromEngine(code);
                return;
            }

            if (consumed > 0)
            {
                os.Sent += consumed;
                if (fin && os.Sent == os.End)
                {
                    os.FinSent = true;
                }
            }
            else if (fin && len == 0 && consumed == 0)
            {
                // Not n > 0: with the window full, a due ACK goes out alone and reports -1.
                os.FinSent = true;   // bare-fin frame went out
            }
            if (n > 0)
            {
                QueueSend(_sendBuf.AsSpan(0, (int)n));
            }
            if (n == 0 && consumed <= 0)
            {
                return;   // engine can't take more now (cwnd/pacing/amplification)
            }
        }
    }

    // The peer acknowledged [offset, offset+datalen): retained chunks below the new watermark can
    // never be retransmitted again and are freed.
    private void OnAckedStreamData(long sid, ulong offset, ulong datalen)
    {
        if (!_outStreams.TryGetValue(sid, out OutStream? os))
        {
            return;
        }
        long ackedTo = (long)(offset + datalen);
        while (os.Chunks.Count > 0)
        {
            (nint p, int l) = os.Chunks.Peek();
            if (os.Base + l > ackedTo)
            {
                break;
            }
            os.Chunks.Dequeue();
            NativeMemory.Free((void*)p);
            os.Base += l;
            _outRetained -= l;
        }
    }

    // Stream fully closed (or the connection is going down): nothing can be retransmitted anymore.
    private void PurgeOutStream(long sid)
    {
        if (!_outStreams.Remove(sid, out OutStream? os))
        {
            return;
        }
        while (os.Chunks.Count > 0)
        {
            (nint p, int l) = os.Chunks.Dequeue();
            NativeMemory.Free((void*)p);
            _outRetained -= l;
        }

        if (_outStreamPool.Count >= MaxPooledStreams)
        {
            return;
        }
        os.Reset();   // SendStream and ReplayOut can still hold it after PumpOut's purge; reset, it has nothing to send
        if (os.Chunks.Capacity > MaxPooledChunks)
        {
            os.Chunks.TrimExcess(MaxPooledChunks);
        }
        _outStreamPool.Push(os);
    }
}
