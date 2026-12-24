namespace ioxide.nghttp3;

/// <summary>
/// The STREAMED request body, for a handler that takes a body reader: dispatch at end-of-headers,
/// body pulled through its <see cref="Nghttp3BodyReader"/> under flow-control
/// pacing, plus all the machinery only this mode uses - the body-wake deferral and window crediting.
/// A buffered response dispatches in RunBuffered, a streamed one in Streamed.
/// Requests recycle when the handler's task has completed AND the stream has left the tables
/// (whichever happens last owns the release; the Pooled flag makes it race-free).
/// </summary>
public sealed partial class Nghttp3Connection
{
    // Credit consumed bytes of a paced request stream back to the peer's flow-control window, but for those that were
    // credited on arrival, before nghttp3 held the stream back.
    internal void CreditBody(long streamId, long bytes)
    {
        if (_held.Count > 0 && _held.TryGetValue(streamId, out (long Held, long Advance) held))
        {
            long advance = Math.Min(held.Advance, bytes);
            _held[streamId] = held with { Advance = held.Advance - advance };
            bytes -= advance;
        }
        _quicConnection.ConsumeStreamData(streamId, bytes);
    }

    internal Reactor Reactor => _quicConnection.Reactor;

    // No reactor owns a connection its driver runs itself, so its caller is the only thread.
    internal bool OffReactor => Reactor is { OnReactorThread: false };

    // The handler is done with the body: credit what it left unread and let the engine credit the rest.
    private void RetireBody(Nghttp3Request request)
    {
        if (request.BodyReader is null)
        {
            return;
        }
        request.BodyReader.Drop();
        if (_sinks.Remove(request.StreamId))
        {
            if (!_held.ContainsKey(request.StreamId))   // one that was held back is credited here to its end
            {
                _quicConnection.SetStreamPaced(request.StreamId, false);
            }
            request.AnsweredEarly = true;
        }
    }

    // Once the response is handed over: STOP_SENDING with H3_NO_ERROR stops the upload and leaves the client the response (RFC 9114 4.1).
    private void StopReadingIfAnsweredEarly(Nghttp3Request request)
    {
        // A reset or the stream's close (Detached) already ended its read side.
        if (!request.AnsweredEarly || request.Detached || _nghttp3Handle == 0 || _protocolFailed)
        {
            return;
        }
        request.AnsweredEarly = false;

        int result = Nghttp3.ih3_shutdown_stream_read(_nghttp3Handle, request.StreamId);
        if (result < 0)
        {
            Console.Error.WriteLine($"[ioxide.nghttp3] IOX-NGH3-013 shutdown_stream_read failed: {Nghttp3.StrError(result)}");
            FailProtocol(result);
            return;
        }

        // Last: its flush can end the connection inline, and the teardown frees nghttp3.
        _quicConnection.StopReading(request.StreamId, H3NoError);
    }

    // A sink with a parked reader became ready mid-PushToEngine; the wake is deferred to FireBodyWakes.
    internal void NoteBodyWake(Nghttp3BodyReader sink)
    {
        if (!_bodyWakes.Contains(sink))
        {
            _bodyWakes.Add(sink);
        }
    }

    private void FireBodyWakes()
    {
        for (int i = 0; i < _bodyWakes.Count; i++)
        {
            _bodyWakes[i].FireIfReady();
        }
        _bodyWakes.Clear();
    }
}
