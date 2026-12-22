using System.Buffers;

namespace ioxide.http3;

/// <summary>
/// The STREAMED-RESPONSE half of the pure-C# HTTP/3 server: headers go out first and the body
/// follows as DATA frames, pushed by the handler through an <see cref="Http3ResponseWriter"/>.
/// </summary>
public sealed partial class Http3Connection
{
    private readonly Stack<Http3ResponseWriter> _writerPool = new();

    // Streamed responses that have not ended, so whatever ends one can reach it.
    private readonly Dictionary<long, Http3ResponseWriter> _writers = new();
    private readonly List<TaskCompletionSource> _capacityWaiters = [];

    /// <summary>True once the connection can no longer make progress; a parked writer gives up.</summary>
    // Includes the connection going away, not just an h3 protocol error. A streamed response
    // parks on this when the peer stops reading - and _fatal alone is never set by a teardown, so
    // after the connection died CanQueueSend was permanently false, IsBroken permanently false, and
    // the writer re-added a capacity waiter nothing would ever release. One leaked handler task,
    // writer, staging buffer and connection graph per abandoned download.
    internal bool IsBroken => _fatal || _peerGone;

    /// <summary>
    /// Serve this connection with each response body produced through a writer rather than
    /// returned whole, dispatched at end-of-stream with the whole request body in
    /// <see cref="Http3Request.Body"/>. The handler owns its stream until it completes the writer.
    /// </summary>
    public Task RunAsync(Func<Http3Request, Http3ResponseWriter, ValueTask> handler)
        => RunStreamedAsync(handler);

    /// <summary>
    /// Both directions streamed: each request is dispatched at END-OF-HEADERS, and the handler
    /// pulls the body through its <see cref="Http3BodyReader"/> while it writes the response.
    /// </summary>
    public Task RunAsync(Func<Http3Request, Http3BodyReader, Http3ResponseWriter, ValueTask> handler)
    {
        _streamBodies = true;
        return RunStreamedAsync((request, writer) => handler(request, request.BodyReader!, writer));
    }

    private async Task RunStreamedAsync(Func<Http3Request, Http3ResponseWriter, ValueTask> handler)
    {
        _quicConnection.OnSendCapacityAvailable = ReleaseCapacityWaiters;
        _quicConnection.OnSendRefused = ResponseRefused;

        try
        {
            await RunCoreAsync(() => DispatchReadyStreamedResponse(handler));
        }
        finally
        {
            ReleaseCapacityWaiters();
        }
    }

    /// <summary>
    /// The streamed dispatch, called from the pass that made each request ready - so the writer's
    /// sends happen inside that pass, like a buffered Submit does.
    /// </summary>
    private void DispatchReadyStreamedResponse(Func<Http3Request, Http3ResponseWriter, ValueTask> handler)
    {
        for (int i = 0; i < _ready.Count && !_fatal; i++)
        {
            if (!TakeReady(_ready[i], out ReqStream? rs))
            {
                continue;
            }
            rs.Request.Freeze();

            Http3ResponseWriter writer = RentWriter(rs.Request.StreamId);
            if (rs.State == ParseState.Refused)
            {
                // Dispatched at its headers and reset as malformed later in the same pass: the
                // handler still runs and learns from its body, but nothing it writes has anywhere to go.
                writer.OnPeerGone();
            }
            _writers[rs.Request.StreamId] = writer;
            _ = ServeAsync(handler, rs, writer);
        }
        _ready.Clear();
    }

    private async Task ServeAsync(Func<Http3Request, Http3ResponseWriter, ValueTask> handler,
        ReqStream rs, Http3ResponseWriter writer)
    {
        try
        {
            await handler(rs.Request, writer);
            await new ReactorSwitch(Reactor);   // back on the reactor, wherever the handler finished
            RetireBody(rs);
            await writer.CompleteAsync();
            StopReadingIfAnsweredEarly(rs);
        }
        catch (Exception exception)
        {
            await new ReactorSwitch(Reactor);
            Console.Error.WriteLine($"[ioxide.http3] IOX-H3-001 request handler faulted: {exception.GetBaseException().Message}");
            RetireBody(rs);
            await writer.FailAsync();
            StopReadingIfAnsweredEarly(rs);
        }
        finally
        {
            AnswerEnded(writer.StreamId);
            _writerPool.Push(writer);
            Recycle(rs);
        }
    }

    /// <summary>Its end is sent, or it will have none. The handler may still be running.</summary>
    internal void AnswerEnded(long streamId) => _writers.Remove(streamId);

    private Http3ResponseWriter RentWriter(long streamId)
    {
        if (_writerPool.TryPop(out Http3ResponseWriter? pooled))
        {
            pooled.Reset(streamId);
            return pooled;
        }
        return new Http3ResponseWriter(this, _quicConnection, streamId);
    }

    /// <summary>Encode and send the HEADERS frame of a streamed response - no content-length.</summary>
    internal void SendStreamedHeaders(long streamId, Http3Response response)
    {
        byte[] fields = Qpack.EncodeResponseFields(response, out int fieldsLen);
        byte[] head = ArrayPool<byte>.Shared.Rent(fieldsLen + 16);

        int w = Varint.Write(head.AsSpan(), 0x1);           // HEADERS
        w += Varint.Write(head.AsSpan(w), fieldsLen);
        fields.AsSpan(0, fieldsLen).CopyTo(head.AsSpan(w));
        w += fieldsLen;

        _quicConnection.SendStream(streamId, head.AsSpan(0, w), fin: false);

        ArrayPool<byte>.Shared.Return(fields);
        ArrayPool<byte>.Shared.Return(head);
    }

    /// <summary>Completes when the connection can accept more sends.</summary>
    internal Task WaitForSendCapacityAsync()
    {
        if (IsBroken)
        {
            return Task.CompletedTask;
        }

        var waiter = new TaskCompletionSource();
        _capacityWaiters.Add(waiter);
        return waiter.Task;
    }

    // A flush that told nobody would return at once and not completed, for a handler that writes until it is told.
    private void ResponseRefused(long streamId)
    {
        if (!_writers.TryGetValue(streamId, out Http3ResponseWriter? writer))
        {
            return;
        }

        writer.OnPeerGone();
        if (_capacityWaiters.Count > 0)
        {
            Reactor.ScheduleOnReactor(static connection => ((Http3Connection)connection!).ReleaseCapacityWaiters(), this);
        }
    }

    private void ReleaseCapacityWaiters()
    {
        if (_capacityWaiters.Count == 0)
        {
            return;
        }

        TaskCompletionSource[] waiting = _capacityWaiters.ToArray();
        _capacityWaiters.Clear();

        foreach (TaskCompletionSource waiter in waiting)
        {
            waiter.TrySetResult();
        }
    }
}
