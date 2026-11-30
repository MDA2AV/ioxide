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
            if (_requests.Remove(item.StreamId, out Nghttp3Request? gone))
            {
                if (!gone.Dispatched || gone.HandlerDone)
                {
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
            // the pool. Without this the writer and its native staging block lived until the
            // CONNECTION closed - one per response, which is what made a streamed response cost
            // several times the memory of a buffered one.
            if (item.Kind == QuicStreamEvent.StopSending && _writers.TryGetValue(item.StreamId, out Nghttp3ResponseWriter? stopped))
            {
                stopped.OnPeerGone();   // never pulled again; a parked flush learns on this pass's drain
            }
            if (item.Kind is not (QuicStreamEvent.Reset or QuicStreamEvent.StopSending))
            {
                ReleaseWriter(item.StreamId);
            }

            int eventResult = item.Kind switch
            {
                QuicStreamEvent.Reset       => Nghttp3.ih3_shutdown_stream_read(_nghttp3Handle, item.StreamId),
                QuicStreamEvent.StopSending => Nghttp3.ih3_shutdown_stream_write(_nghttp3Handle, item.StreamId),
                _                                  => Nghttp3.ih3_close_stream(_nghttp3Handle, item.StreamId, item.AppError),
            };
            if (eventResult < 0)
            {
                Console.Error.WriteLine($"[ioxide.nghttp3] stream {item.Kind} handling failed: {Nghttp3.StrError(eventResult)}");
                FailProtocol(eventResult);
            }

            return;
        }

        long readResult;
        ReadOnlySpan<byte> payload = item.AsSpan();   // covers arena-backed and pooled items alike
        fixed (byte* payloadPointer = payload)
        {
            readResult = Nghttp3.ih3_read_stream(_nghttp3Handle, item.StreamId, payloadPointer, (nuint)payload.Length, item.Fin ? 1 : 0);
        }

        if (readResult < 0)
        {
            // RFC 9114 4.1.2: a malformed request is an error of its stream, not of the connection.
            // Only on a request stream: from any other, nghttp3 is reporting a request the QPACK
            // encoder stream unblocked, and nothing says which one.
            if (readResult is Nghttp3.NGHTTP3_ERR_MALFORMED_HTTP_HEADER or Nghttp3.NGHTTP3_ERR_MALFORMED_HTTP_MESSAGING
                && (item.StreamId & 0x3) == 0)
            {
                RefuseMalformed(item.StreamId, payload.Length);
                return;
            }

            Console.Error.WriteLine($"[ioxide.nghttp3] read_stream failed: {Nghttp3.StrError((int)readResult)}");
            FailProtocol((int)readResult);

            return;
        }

        // Paced stream: readResult is nghttp3's creditable share of these bytes (framing/QPACK overhead,
        // excluding DATA payload - that credits as the handler consumes it from the sink).
        if (readResult > 0 && _sinks.ContainsKey(item.StreamId))
        {
            _quicConnection.ConsumeStreamData(item.StreamId, readResult);
        }
    }

    /// <summary>
    /// A malformed request - a field it may not carry, a pseudo-header missing or out of place, a body
    /// that disagrees with its content-length - is reset with H3_MESSAGE_ERROR, and the connection serves
    /// on. nghttp3 calls every error nghttp3_conn_read_stream returns fatal, with nothing but
    /// nghttp3_conn_del to follow. Yet it raises these two before anything outside the stream has
    /// changed (read in the pinned source, scripts/build-nghttp3-native.sh; read it again on a bump):
    /// what is broken is the stream, left part way through a frame. So nghttp3 must never parse it
    /// again, and with its read side shut it takes whatever else arrives for the stream as read.
    /// </summary>
    private void RefuseMalformed(long streamId, int itemLength)
    {
        int result = Nghttp3.ih3_shutdown_stream_read(_nghttp3Handle, streamId);
        if (result < 0)
        {
            Console.Error.WriteLine($"[ioxide.nghttp3] shutdown_stream_read failed: {Nghttp3.StrError(result)}");
            FailProtocol(result);
            return;
        }
        Nghttp3.ih3_shutdown_stream_write(_nghttp3Handle, streamId);   // an answer already given goes no further

        // A request that ended its headers in this pass is waiting to be dispatched, and never is.
        _readyStreamIds.Remove(streamId);

        if (_sinks.TryGetValue(streamId, out Nghttp3BodyReader? sink))
        {
            // A handler already reading the body is told by its next read; a body no handler holds goes now.
            if (_requests.TryGetValue(streamId, out Nghttp3Request? request) && request.Dispatched)
            {
                sink.Fail("the request was malformed: its stream was reset with H3_MESSAGE_ERROR");
            }
            else
            {
                sink.Drop();
            }

            // A paced stream's bytes are credited by us, and nghttp3 counted none of the item it refused:
            // all of it is credited here. Some may be credited twice - what the reader took of it, or all
            // of it in the pass that began the pacing - which is permission, never obligation. The reader
            // stays registered until the transport reports the stream gone, so what nghttp3 swallows for
            // the stream until then is credited too.
            _quicConnection.ConsumeStreamData(streamId, itemLength);
        }

        // A streamed response ends with its stream, and a writer nobody told would flush into nothing and never park.
        if (_writers.TryGetValue(streamId, out Nghttp3ResponseWriter? writer))
        {
            writer.OnPeerGone();
        }

        // Last, once nghttp3 has let the stream go: its flush can pump egress. The request leaves the
        // tables when the transport reports the stream gone, as after any reset.
        _quicConnection.ResetStream(streamId, H3MessageError);
    }
}
