using System.Runtime.CompilerServices;

namespace ioxide.nghttp3;

/// <summary>
/// The BUFFERED response, both handler shapes. With the body assembled, dispatch is at end-of-stream
/// with all of it in <see cref="Nghttp3Request.Body"/>, and requests recycle the moment their
/// valid-until-return contract ends - right after a sync handler returns, or when an async
/// handler's task completes (sole owner: the request left _requests at dispatch). A handler that
/// takes a body reader shares the async dispatch, at end-of-headers (see RequestBody).
/// </summary>
public sealed partial class Nghttp3Connection
{
    /// <summary>Buffered, synchronous: dispatch at end-of-stream with the whole body pre-assembled
    /// into <see cref="Nghttp3Request.Body"/>; the handler computes and returns - it must not wait
    /// for anything (blocking would stall the reactor). Return this task from the QuicHandle: the reactor
    /// lets go of the connection when it ends.</summary>
    public Task RunAsync(Func<Nghttp3Request, Nghttp3Response> handler)
        => RunCoreAsync(() =>
        {
            DispatchBufferedSync(handler);
            PumpEgress();
        });

    /// <summary>Buffered, asynchronous: same end-of-stream dispatch and pre-assembled
    /// <see cref="Nghttp3Request.Body"/>, but the handler may await (a database, a cache - any
    /// ioxide-native awaitable resumes inline on the reactor). Return this task from the QuicHandle: the
    /// reactor lets go of the connection when it ends.</summary>
    public Task RunAsync(Func<Nghttp3Request, ValueTask<Nghttp3Response>> handler)
        => RunCoreAsync(() =>
        {
            DispatchBufferedAsync(handler);
            PumpEgress();
        });

    /// <summary>Streamed request body: dispatch at END-OF-HEADERS, the body pulled through the
    /// handler's <see cref="Nghttp3BodyReader"/> while the request stream is flow-control paced - a
    /// slow consumer freezes the peer's window instead of buffering (memory bound = one window, not
    /// the body size). The handler must resume on the reactor (every ioxide await does). Return this task
    /// from the QuicHandle: the reactor lets go of the connection when it ends.</summary>
    public Task RunAsync(Func<Nghttp3Request, Nghttp3BodyReader, ValueTask<Nghttp3Response>> handler)
    {
        _streamBodies = true;
        Func<Nghttp3Request, ValueTask<Nghttp3Response>> buffered = request => handler(request, request.BodyReader!);
        return RunCoreAsync(() =>
        {
            DispatchBufferedAsync(buffered);
            PumpEgress();
        });
    }

    // A malformed request, fields past MaxHeaderListSize or an assembled body past MaxRequestBytes, from the callbacks: it
    // is reset and never dispatched, and the rest of it is dropped as it arrives. Only the QUIC stream is reset - this runs
    // inside nghttp3, which must not be re-entered - and nghttp3 lets the stream go when the transport reports it closed.
    private void Refuse(Nghttp3Request request, ulong code)
    {
        request.Refused = true;
        request.DropBody();
        _quicConnection.ResetStream(request.StreamId, code);
    }

    private void DispatchBufferedSync(Func<Nghttp3Request, Nghttp3Response> handler)
    {
        for (int i = 0; i < _readyStreamIds.Count && !_protocolFailed; i++)
        {
            if (!_requests.Remove(_readyStreamIds[i], out Nghttp3Request? request))
            {
                continue;
            }
            request.Dispatched = true;
            request.Freeze();   // arena is final - materialize the public memories

            Nghttp3Response response;
            try
            {
                response = handler(request);
            }
            catch (Exception exception)
            {
                ReportHandlerFault(request, exception);
                response = new Nghttp3Response { Status = 500 };
            }

            QueueAnswer(request, response);
            ReleaseRequest(request);   // sync handler returned - the contract just ended
        }
        _readyStreamIds.Clear();
    }

    private void DispatchBufferedAsync(Func<Nghttp3Request, ValueTask<Nghttp3Response>> handler)
    {
        for (int i = 0; i < _readyStreamIds.Count && !_protocolFailed; i++)
        {
            long streamId = _readyStreamIds[i];
            if (!TakeReady(streamId, out Nghttp3Request? request))
            {
                continue;
            }
            request.Dispatched = true;
            request.Freeze();   // arena is final - materialize the public memories

            ValueTask<Nghttp3Response> pending;
            try
            {
                pending = handler(request);
            }
            catch (Exception exception)
            {
                ReportHandlerFault(request, exception);
                RetireBody(request);
                QueueResponse(streamId, new Nghttp3Response { Status = 500 });
                RequestHandled(request);
                continue;
            }

            if (pending.IsCompletedSuccessfully)
            {
                RetireBody(request);
                QueueAnswer(request, pending.Result);   // fast path: the handler never awaited
                RequestHandled(request);
            }
            else
            {
                _quicConnection.SetStreamInUse(streamId, true);
                _ = CompleteBufferedAsync(pending, request);
            }
        }
        _readyStreamIds.Clear();
    }

    // Continuation for a handler that awaited (body chunks, a db call): resumes inline on the
    // reactor; submit + pump unless the connection died underneath it.
    private async Task CompleteBufferedAsync(ValueTask<Nghttp3Response> pending, Nghttp3Request request)
    {
        Nghttp3Response response;
        try
        {
            response = await pending;
        }
        catch (Exception exception)
        {
            await new ReactorSwitch(Reactor);   // the hook runs on the reactor, wherever the handler finished
            ReportHandlerFault(request, exception);
            response = new Nghttp3Response { Status = 500 };
        }

        await new ReactorSwitch(Reactor);   // back on the reactor, wherever the handler finished
        _quicConnection.SetStreamInUse(request.StreamId, false);
        request.HandlerDone = true;
        RetireBody(request);

        if (_nghttp3Handle != 0 && !_protocolFailed)
        {
            QueueAnswer(request, response);
            PumpEgress();
        }
        StopReadingIfAnsweredEarly(request);

        // RequestHandled's release, kept after the submit: the response may slice the request's memory.
        if (!_streamBodies || request.Detached)
        {
            ReleaseRequest(request);
        }
    }

    // A null answer has submitted nothing, so it gets what a handler that threw gets. Tested, not caught: a catch
    // around the submit stops the JIT inlining its P/Invoke.
    private void QueueAnswer(Nghttp3Request request, Nghttp3Response response)
    {
        if (response is null)
        {
            AnswerNull(request);
            return;
        }
        QueueResponse(request.StreamId, response);
    }

    // Out of line, as only a handler that answered null comes here.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AnswerNull(Nghttp3Request request)
    {
        ReportHandlerFault(request, new NullReferenceException());
        QueueResponse(request.StreamId, new Nghttp3Response { Status = 500 });
    }
}
