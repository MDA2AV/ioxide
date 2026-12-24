namespace ioxide.nghttp3;

/// <summary>Ingress: one recv-queue item at a time into nghttp3 (bytes via ih3_read_stream, QUIC
/// stream lifecycle mirrored into shutdown/close calls). nghttp3's callbacks fire synchronously
/// inside these calls and deposit into the per-stream assembly state.</summary>
public sealed partial class Nghttp3Connection
{
    private unsafe void PushToEngine(in QuicRecvRing.Delivery item)
    {
        // Lifecycle items: mirror the QUIC stream state into nghttp3 so a cancelled request is
        // torn down on both sides instead of half-ignored (a dangling stream keeps per-stream
        // state alive and can feed the peer a confusing half-open response).
        if (item.Kind != QuicStreamEvent.Data)
        {
            bool dispatched = false;
            if (_requests.Remove(item.StreamId, out Nghttp3Request? gone))
            {
                dispatched = gone.Dispatched;
                if (!gone.Dispatched || gone.HandlerDone)
                {
                    if (!gone.Dispatched && _held.ContainsKey(item.StreamId))
                    {
                        gone.BodyReader?.Drop();   // it was held back, so it is owed, and no handler will read it
                    }
                    ReleaseRequest(gone);   // never exposed, or the handler already finished
                }
                else
                {
                    gone.Detached = true;   // streaming handler still running - it recycles on completion
                }
            }
            if (_sinks.Remove(item.StreamId, out Nghttp3BodyReader? deadSink))
            {
                // Still a sink, so its fin never came: a parked read learns on this pass's FireBodyWakes.
                deadSink.Fail("the request stream went away before its body ended");
            }

            // The stream is going away, so its streamed-response writer is done: hand it back to
            // the pool, rather than keep it and its native staging block until the CONNECTION closes.
            if (item.Kind == QuicStreamEvent.StopSending && _writers.TryGetValue(item.StreamId, out Nghttp3ResponseWriter? stopped))
            {
                stopped.OnPeerGone();   // never pulled again; a parked flush learns on this pass's drain
            }
            if (item.Kind is not (QuicStreamEvent.Reset or QuicStreamEvent.StopSending))
            {
                ReleaseWriter(item.StreamId);
                if (_held.TryGetValue(item.StreamId, out (long Held, long Advance) left))
                {
                    CreditBody(item.StreamId, left.Held);   // unread, it still takes up the connection's window
                    _held.Remove(item.StreamId);
                }
            }

            int eventResult = item.Kind switch
            {
                QuicStreamEvent.Reset       => Nghttp3.ih3_shutdown_stream_read(_nghttp3Handle, item.StreamId),
                QuicStreamEvent.StopSending => Nghttp3.ih3_shutdown_stream_write(_nghttp3Handle, item.StreamId),
                _                                  => Nghttp3.ih3_close_stream(_nghttp3Handle, item.StreamId, item.AppError),
            };
            if (eventResult < 0)
            {
                Console.Error.WriteLine($"[ioxide.nghttp3] IOX-NGH3-011 stream {item.Kind} handling failed: {Nghttp3.StrError(eventResult)}");
                FailProtocol(eventResult);
            }

            // Cut short, or reset before anything of it arrived: with no handler to answer it, its stream would stay open
            // for good (RFC 9114 4.1).
            if (item.Kind == QuicStreamEvent.Reset && (item.StreamId & 0x3) == 0x0 && !dispatched)
            {
                _quicConnection.ResetStream(item.StreamId, H3RequestIncomplete);
            }

            return;
        }

        // Asked before the read: that one can end the body, and take its sink away.
        bool paced = _sinks.ContainsKey(item.StreamId) || _held.ContainsKey(item.StreamId);
        long readResult;
        _bodyBytes = 0;
        ReadOnlySpan<byte> payload = item.AsSpan();   // covers arena-backed and pooled items alike
        fixed (byte* payloadPointer = payload)
        {
            readResult = Nghttp3.ih3_read_stream(_nghttp3Handle, item.StreamId, payloadPointer, (nuint)payload.Length, item.Fin ? 1 : 0);
        }

        // A connection error, whatever the error, a malformed request's included: nghttp3 allows
        // nothing after it but nghttp3_conn_del (its docs for nghttp3_conn_read_stream).
        if (readResult < 0)
        {
            Console.Error.WriteLine($"[ioxide.nghttp3] IOX-NGH3-012 read_stream failed: {Nghttp3.StrError((int)readResult)}");
            FailProtocol((int)readResult);

            return;
        }

        // Paced stream: readResult is nghttp3's creditable share of these bytes (framing/QPACK overhead,
        // excluding DATA payload - that credits as the handler consumes it from the sink).
        if (readResult > 0 && paced)
        {
            CreditBody(item.StreamId, readResult);
        }

        // Neither read nor handed over: it came behind a field section that waits for the peer's QPACK encoder stream, and
        // nghttp3 holds all of it. Paced from here on, that is a window of it at most.
        long heldBack = payload.Length - readResult - _bodyBytes;
        if (heldBack > 0)
        {
            (long held, long advance) = _held.GetValueOrDefault(item.StreamId);
            _held[item.StreamId] = (held + heldBack, paced ? advance : heldBack);
            _quicConnection.SetStreamPaced(item.StreamId, true);
        }
    }
}
