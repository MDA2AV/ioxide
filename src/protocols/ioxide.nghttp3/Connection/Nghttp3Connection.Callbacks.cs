using System.Runtime.InteropServices;

namespace ioxide.nghttp3;

/// <summary>
/// Unmanaged callbacks from the shim (reactor thread, synchronously inside ih3_read_stream). Pure
/// depositors: they fill the per-stream assembly state and never dispatch or wake anything - the
/// code after the native call unwinds (DispatchReady / FireBodyWakes) acts on what they left.
/// Every byte* dies when the callback returns (nghttp3 rcbufs / our own fed buffer), so anything
/// kept is copied here, into the request arena or the body storage.
/// </summary>
public sealed partial class Nghttp3Connection
{
    private static unsafe Nghttp3Connection From(void* user)
        => (Nghttp3Connection)GCHandle.FromIntPtr((nint)user).Target!;

    /// <summary>
    /// Records a fault from a callback and fails the connection. Nothing may be thrown from here:
    /// native nghttp3 frames sit between these entry points and any managed caller, so an escaping
    /// exception does not fault the connection - it aborts the PROCESS, uncatchably and with no
    /// stack.
    ///
    /// Teardown cannot happen here either, for the same reason it could not on the QUIC side: the
    /// engine is still on the stack below. _protocolFailed is the flag the run loops already check
    /// once the native call unwinds.
    /// </summary>
    private static unsafe void Fault(void* user, Exception e)
    {
        try
        {
            Nghttp3Connection connection = From(user);
            connection.FailInternal();
            Console.Error.WriteLine($"[ioxide.nghttp3] IOX-NGH3-002 callback faulted, failing the connection: {e}");
        }
        catch
        {
            // The handler is the last frame before native code, so it is guarded too: resolving the
            // connection or formatting the message can itself throw, and that throw would be the
            // process.
        }
    }

    [UnmanagedCallersOnly]
    private static unsafe void CallbackBeginHeaders(void* user, long streamId)
    {
        try
        {
            Nghttp3Connection connection = From(user);
            // Create-if-absent: a second header block on the same stream is a TRAILERS section and
            // must NOT replace the assembled request (fields of it are dropped in CallbackHeader).
            if (!connection._requests.ContainsKey(streamId))
            {
                connection._requests[streamId] = connection.RentRequest(streamId);
            }
        }
        catch (Exception e)
        {
            Fault(user, e);
        }
    }

    [UnmanagedCallersOnly]
    private static unsafe void CallbackHeader(void* user, long streamId, byte* name, nuint nameLen, byte* value, nuint valueLen)
    {
        try
        {
            Nghttp3Connection connection = From(user);
            if (!connection._requests.TryGetValue(streamId, out Nghttp3Request? request) || request.HeadersDone || request.Refused)
            {
                return;   // trailer fields: not surfaced (and never appended into a live request)
            }

            request.FieldsLeft -= (long)(nameLen + valueLen) + 32;
            if (request.FieldsLeft < 0)
            {
                connection.Refuse(request, H3ExcessiveLoad);
                return;
            }

            // Copy now - nghttp3 reclaims both rcbufs when this callback returns. Pseudo-headers
            // route by byte compare; nothing is decoded to text anywhere in the library.
            var headerName = new ReadOnlySpan<byte>(name, (int)nameLen);
            if (headerName.Length > 0 && headerName[0] == (byte)':')
            {
                (int Off, int Len) valueRange = request.Append(value, (int)valueLen);
                if      (headerName.SequenceEqual(":method"u8))    request.MethodR = valueRange;
                else if (headerName.SequenceEqual(":path"u8))      request.PathR = valueRange;
                else if (headerName.SequenceEqual(":scheme"u8))    request.SchemeR = valueRange;
                else if (headerName.SequenceEqual(":authority"u8)) request.AuthorityR = valueRange;
                return;
            }

            (int Off, int Len) nameRange = request.Append(name, (int)nameLen);
            (int Off, int Len) valueDataRange = request.Append(value, (int)valueLen);
            request.HeaderRanges.Add((nameRange.Off, nameRange.Len, valueDataRange.Off, valueDataRange.Len));
            if (headerName.SequenceEqual("host"u8))
            {
                request.HostR = valueDataRange;
            }
        }
        catch (Exception e)
        {
            Fault(user, e);
        }
    }

    [UnmanagedCallersOnly]
    private static unsafe void CallbackEndHeaders(void* user, long streamId, int fin)
    {
        try
        {
            Nghttp3Connection connection = From(user);
            if (!connection._requests.TryGetValue(streamId, out Nghttp3Request? request) || request.HeadersDone)
            {
                return;
            }
            request.HeadersDone = true;

            // Here, in either mode: an assembled request is dispatched at its end, where a fin that
            // came with the HEADERS and one sent on its own after them can no longer be told apart.
            request.HasBody = fin == 0;

            if (request.IsMalformed && !request.Refused)
            {
                connection.Refuse(request, H3MessageError);
            }

            if (connection._unanswered >= MaxUnanswered && !request.Refused)
            {
                connection.Refuse(request, Nghttp3ErrorCode.RequestRejected);
            }

            if (!connection._streamBodies || request.Refused)
            {
                return;   // buffered: body (if any) follows via CallbackData; dispatch at CallbackEndStream
            }

            // Streaming: THIS is the dispatch point. Bodyless requests (fin rode the headers) share
            // one pre-ended reader - no sink allocation, no pacing; bodied ones get a paced sink.
            if (fin != 0)
            {
                request.BodyReader = Nghttp3BodyReader.Ended;
            }
            else
            {
                var sink = new Nghttp3BodyReader(connection, streamId, ended: false);
                request.BodyReader = sink;
                connection._sinks[streamId] = sink;
                connection._quicConnection.SetStreamPaced(streamId, true);
            }

            request.Complete = true;
            connection._readyStreamIds.Add(streamId);
        }
        catch (Exception e)
        {
            Fault(user, e);
        }
    }

    [UnmanagedCallersOnly]
    private static unsafe void CallbackData(void* user, long streamId, byte* data, nuint dataLen)
    {
        try
        {
            Nghttp3Connection connection = From(user);
            connection._bodyBytes += (long)dataLen;
            connection._sinks.TryGetValue(streamId, out Nghttp3BodyReader? sink);
            connection.CreditHeldBack(streamId, (long)dataLen, toReader: sink is not null);
            if (connection._streamBodies)
            {
                sink?.Push(new ReadOnlySpan<byte>(data, (int)dataLen));
                return;
            }

            if (connection._requests.TryGetValue(streamId, out Nghttp3Request? request) && !request.Refused)
            {
                if (request.BodyLen + (long)dataLen > connection._options.MaxRequestBytes)
                {
                    connection.Refuse(request, H3ExcessiveLoad);
                    return;
                }
                request.AppendBody(new ReadOnlySpan<byte>(data, (int)dataLen));
            }
        }
        catch (Exception e)
        {
            Fault(user, e);
        }
    }

    [UnmanagedCallersOnly]
    private static unsafe void CallbackEndStream(void* user, long streamId)
    {
        try
        {
            Nghttp3Connection connection = From(user);
            if (connection._streamBodies)
            {
                if (connection._sinks.Remove(streamId, out Nghttp3BodyReader? sink))
                {
                    sink.End();
                }
                return;
            }

            if (connection._requests.TryGetValue(streamId, out Nghttp3Request? request) && !request.Complete && !request.Refused)
            {
                request.Complete = true;
                connection._readyStreamIds.Add(streamId);
            }
        }
        catch (Exception e)
        {
            Fault(user, e);
        }
    }

    // Bytes nghttp3 held back and has now read, but for a body's, which CallbackData was given.
    [UnmanagedCallersOnly]
    private static unsafe void CallbackDeferredConsume(void* user, long streamId, nuint consumed)
    {
        try
        {
            From(user).CreditHeldBack(streamId, (long)consumed);
        }
        catch (Exception e)
        {
            Fault(user, e);
        }
    }

    // nghttp3 read bytes of a stream: credited here if it ever held it back, but for what a body reader credits as it is read.
    private void CreditHeldBack(long streamId, long bytes, bool toReader = false)
    {
        if (_held.Count == 0 || !_held.TryGetValue(streamId, out (long Held, long Advance) held))
        {
            return;
        }
        _held[streamId] = held with { Held = Math.Max(0, held.Held - bytes) };
        if (!toReader)
        {
            CreditBody(streamId, bytes);
        }
    }

    /// <summary>
    /// nghttp3 wants body bytes for a streamed response. Runs INSIDE its writev, so it resolves
    /// the writer and returns - anything that would re-enter nghttp3 (a resume) is deferred.
    /// </summary>
    [UnmanagedCallersOnly]
    private static unsafe void CallbackReadBody(void* user, long streamId, byte** buffer, nuint* length, int* fin)
    {
        try
        {
            Nghttp3Connection connection = From(user);
            connection.PullStreamedBody(streamId, buffer, length, fin);
        }
        catch (Exception e)
        {
            Fault(user, e);
        }
    }

    // A request nghttp3 rejects after our GOAWAY, or an unknown uni stream: the peer is told, and a
    // rejected request stops counting as owed. Aborting both ways covers what nghttp3 asks of either.
    [UnmanagedCallersOnly]
    private static unsafe void CallbackAbortStream(void* user, long streamId, ulong appErrorCode)
    {
        try
        {
            From(user)._quicConnection.ResetStream(streamId, appErrorCode);
        }
        catch (Exception e)
        {
            Fault(user, e);
        }
    }

}
