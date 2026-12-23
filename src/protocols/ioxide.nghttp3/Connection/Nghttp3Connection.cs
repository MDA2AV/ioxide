using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using ioxide;

// ReSharper disable SuggestVarOrType_BuiltInTypes

namespace ioxide.nghttp3;

/// <summary>
/// HTTP/3 over any <see cref="QuicConnection"/>: feeds the connection's stream items into nghttp3
/// and drains its egress back through SendStream. Use from a <c>Reactor.QuicHandle</c>:
///
/// <code>
/// reactor.QuicHandle = conn => new Nghttp3Connection(conn).RunAsync(
///     static request => Nghttp3Response.Text("hello"));
/// </code>
///
/// One instance per connection, served by <c>RunAsync</c>, whose handler's parameters choose both
/// directions: one that returns a response answers whole, one given an
/// <see cref="Nghttp3ResponseWriter"/> streams it; one given an <see cref="Nghttp3BodyReader"/> is
/// dispatched at end-of-headers and pulls the body under flow-control pacing, one without gets it
/// assembled in full at end-of-stream. Everything runs on the reactor thread; request objects (arena,
/// header lists, body buffer) are pooled per connection and recycled when the handler's
/// valid-until-return contract ends.
///
/// A request nghttp3 finds malformed (RFC 9114 4.1.2) closes the whole connection with
/// H3_MESSAGE_ERROR, and every request on it ends with it. nghttp3 treats every error it returns from
/// reading a stream as a connection error, and allows nothing after it but deleting the connection.
/// RFC 9114 section 8 allows treating a stream error as a connection error.
/// </summary>
public sealed partial class Nghttp3Connection : IDisposable
{
    private readonly QuicConnection _quicConnection;
    // The native ih3_conn* from the shim (wraps the nghttp3_conn plus per-stream body state).
    // 0 = not stood up yet (setup is lazy, first post-handshake wake) or already disposed - the
    // guard Submit/Drain check before touching native memory.
    private nint _nghttp3Handle;
    private GCHandle _self;
    private bool _protocolFailed;

    // The handler takes a body reader: a request is dispatched at end-of-headers, its stream paced.
    private bool _streamBodies;
    private bool _draining;

    // RFC 9114 H3_NO_ERROR - the application error code a graceful close carries.
    private const ulong H3NoError = 0x100;

    // RFC 9114 H3_INTERNAL_ERROR: what a failure that cannot name itself closes with.
    private const ulong H3InternalError = 0x102;

    // RFC 9114 H3_GENERAL_PROTOCOL_ERROR: what a connection that did not negotiate h3 is refused with.
    private const ulong H3GeneralProtocolError = 0x101;

    // RFC 9114 H3_EXCESSIVE_LOAD: what a request whose fields or assembled body passed their limit is reset with.
    private const ulong H3ExcessiveLoad = 0x107;

    // RFC 9114 H3_MESSAGE_ERROR: what a malformed request that nghttp3 lets through is reset with.
    private const ulong H3MessageError = 0x10e;

    // RFC 9114 H3_REQUEST_INCOMPLETE: what a request the client cut short is reset with.
    private const ulong H3RequestIncomplete = 0x10d;

    // What the peer must be told, or null when there is nothing to tell it. Deliberately NOT
    // _protocolFailed: that flag also means "stop looping", and TearDownStreamed sets it on a
    // perfectly clean streamed response purely to unpark waiters. A connection that dies without a
    // code leaves the client waiting on a request that will never be answered, and no idle bound
    // rescues it: the shim sets no max_idle_timeout, and the transport's sweep is refreshed by ANY
    // inbound datagram.
    private ulong? _peerCode;

    /// <summary>
    /// A failure nghttp3 reported, and the h3 code it means, by nghttp3's own mapping
    /// (<c>nghttp3_err_infer_quic_app_error_code</c>): anything it does not recognise becomes
    /// H3_GENERAL_PROTOCOL_ERROR.
    /// </summary>
    private void FailProtocol(int libError)
    {
        // First failure wins - later ones are usually consequences of it, and the peer can only be
        // told once.
        _peerCode ??= Nghttp3.ih3_app_error_code(libError);
        _protocolFailed = true;
    }

    /// <summary>
    /// A failure of ours rather than of the protocol - a control stream that would not open, a
    /// callback that threw. H3_INTERNAL_ERROR is the honest code for it.
    /// </summary>
    private void FailInternal()
    {
        _peerCode ??= H3InternalError;
        _protocolFailed = true;
    }

    /// <summary>
    /// A handler threw: the host's <see cref="Nghttp3Options.OnHandlerFault"/> is told, or without
    /// one stderr is. On the reactor, before the request is ended. Unlike the failures above, it
    /// fails nothing but its own request.
    /// </summary>
    private void ReportHandlerFault(Nghttp3Request request, Exception exception)
    {
        Action<Nghttp3Request, Exception>? onFault = _options.OnHandlerFault;
        if (onFault is null)
        {
            Console.Error.WriteLine($"[ioxide.nghttp3] IOX-NGH3-001 request handler faulted: {exception.GetBaseException().Message}");
            return;
        }

        try
        {
            onFault(request, exception);
        }
        catch
        {
            // The host's own code, run where the stack is cleaning up after the handler: the
            // request still has to be ended, so nothing the hook throws may get in the way.
        }
    }

    /// <summary>
    /// Tell the peer why, if there is a why. Called from the run loop's finally, where the handler's
    /// task is about to end: without it the transport keeps the connection registered and routable,
    /// and the client's request never completes.
    /// </summary>
    private void CloseWithPeerCode()
    {
        if (_peerCode is ulong code)
        {
            _quicConnection.Close(code);
        }
    }

    private readonly Dictionary<long, Nghttp3Request> _requests = new();
    private readonly List<long> _readyStreamIds = [];
    private readonly byte[] _egress = new byte[16 * 1024];

    // Streaming mode: per-request body sinks (paced streams) and their deferred wakes.
    private readonly Dictionary<long, Nghttp3BodyReader> _sinks = new();
    private readonly List<Nghttp3BodyReader> _bodyWakes = [];

    // The streams that are paced with no sink of their own, or before they have one: nghttp3 held bytes back of them, or
    // their handler is done with the body. How many bytes it still holds, and how many of those, the oldest, were credited on arrival.
    private readonly Dictionary<long, (long Held, long Credited)> _held = new();
    private readonly List<long> _pacedThisPass = [];   // the rest of what this pass has of these was credited on arrival
    private bool _credited;    // whether what the read in hand brings was credited on arrival
    private long _bodyBytes;   // what the read in hand gave CallbackData

    // Retired Nghttp3Request instances, reused verbatim (arena array, list capacities). A bound, not
    // an obligation: overflow falls to the GC.
    private readonly Stack<Nghttp3Request> _requestPool = new();
    private const int RequestPoolMax = 64;

    // The transport lets a client have 100 requests open, but the stream of one it cancels closes while its handler
    // runs on. So handlers whose answer has not ended count too, and a new request past this many is refused: twice the
    // 100, as a client that cancels all it has open, a browser leaving a page, asks for as many again at once.
    private const int MaxUnanswered = 200;
    private int _unanswered;

    private readonly Nghttp3Options _options;

    public Nghttp3Connection(QuicConnection quicConnection, Nghttp3Options? options = null)
    {
        _quicConnection = quicConnection;
        _options = options ?? Nghttp3Options.Default;

        // A response larger than the QUIC send-retention window is drained in PumpEgress under
        // backpressure (it stops at the high-water); this resumes it as acks free retention, since
        // the run loop only wakes on inbound request data - not on the acks of a download.
        _quicConnection.OnSendCapacityAvailable = () => PumpEgress();
        _quicConnection.OnSendRefused = ResponseRefused;
    }

    /// <summary>
    /// The one serving loop. Each entry point hands it the dispatch for its mode, which also moves
    /// the egress that mode produces, and a streamed response the teardown its writers need ahead
    /// of the close.
    /// </summary>
    private async Task RunCoreAsync(Action dispatch, Action? tearDown = null)
    {
        try
        {
            while (true)
            {
                QuicRecvSnapshot snapshot = await _quicConnection.ReadAsync();

                if (_nghttp3Handle == 0 && !_protocolFailed && !TrySetup())
                {
                    FailInternal();
                }

                while (_quicConnection.TryGetDelivery(in snapshot, out QuicRecvRing.Delivery item))
                {
                    if (!_protocolFailed)
                    {
                        PushToEngine(in item);
                    }
                    _quicConnection.ReturnBuffer(in item);
                }
                _pacedThisPass.Clear();

                if (!_protocolFailed)
                {
                    // Deferred body wakes first: a resumed body-await may complete its request and
                    // its Submit/Drain rides this same pass. nghttp3 has fully unwound here.
                    FireBodyWakes();
                    dispatch();
                    CloseIfShutdownComplete();
                }

                if (snapshot.IsClosed || _protocolFailed)
                {
                    break;
                }
                _quicConnection.ResetRead();
            }
        }
        finally
        {
            TearDown(tearDown);
        }
    }

    // Not inline in RunCoreAsync's finally: a loop in a handler stops the JIT tiering the run loop
    // up, so it never gets PGO, and every buffered request cost 9% more.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void TearDown(Action? tearDown)
    {
        // Unpark any handler still awaiting a body: its reads say the body was cut off, and its
        // response submit no-ops against the disposed engine. In-flight requests die with the connection.
        foreach (Nghttp3BodyReader sink in _sinks.Values)
        {
            sink.Abort();   // its handler may still be running, on a chunk it was handed
        }
        FireBodyWakes();
        _sinks.Clear();

        tearDown?.Invoke();

        // Nothing else closes it: the reactor's release when this task ends does not.
        CloseWithPeerCode();

        Dispose();
    }

    /// <summary>
    /// Begin graceful shutdown: a GOAWAY rides out on the control stream, NEW request streams are
    /// rejected, in-flight requests complete normally, and once nghttp3 reports the connection
    /// drained the run loop closes the QUIC connection with H3_NO_ERROR. Reactor thread only -
    /// callable from inside a handler. Idempotent. The hard deadline is the host's job: keep the
    /// QuicConnection and call its Close() directly if the drain outlasts your grace period.
    /// </summary>
    public void Shutdown()
    {
        if (_draining || _protocolFailed || _nghttp3Handle == 0)
        {
            return;
        }
        _draining = true;

        int shutdownResult = Nghttp3.ih3_shutdown(_nghttp3Handle);
        if (shutdownResult != 0)
        {
            Console.Error.WriteLine($"[ioxide.nghttp3] IOX-NGH3-007 shutdown failed: {Nghttp3.StrError(shutdownResult)}");
            FailProtocol(shutdownResult);
            return;
        }
        PumpEgress();   // the GOAWAY leaves now, ahead of any in-flight responses
    }

    // Run from each loop pass after Drain: once every accepted stream has completed, say goodbye
    // at the transport level. Close -> MarkClosed wakes the next ReadAsync with a closed snapshot,
    // which exits the loop.
    private void CloseIfShutdownComplete()
    {
        if (_draining && !_protocolFailed && _nghttp3Handle != 0 && Nghttp3.ih3_is_drained(_nghttp3Handle) != 0)
        {
            _quicConnection.Close(H3NoError);
        }
    }

    // request pooling

    private Nghttp3Request RentRequest(long streamId)
    {
        if (_requestPool.TryPop(out Nghttp3Request? request))
        {
            request.Pooled = false;
            request.StreamId = streamId;
            request.FieldsLeft = _options.MaxHeaderListSize;

            return request;
        }
        return new Nghttp3Request { StreamId = streamId, FieldsLeft = _options.MaxHeaderListSize };
    }

    // Legal exactly when the valid-until-return contract has ended (sync: handler returned;
    // streaming: handler task completed AND the stream is out of the dictionaries). Idempotent.
    private void ReleaseRequest(Nghttp3Request request)
    {
        if (request.Pooled)
        {
            return;
        }
        request.Reset(0);   // returns the pooled body buffer, clears ranges/lists, keeps the arena
        request.Pooled = true;
        if (_requestPool.Count < RequestPoolMax)
        {
            _requestPool.Push(request);
        }
    }

    // engine setup / teardown

    // Open the server's uni streams (control + QPACK enc/dec) and stand up nghttp3. Runs on the
    // first post-handshake wake; the SETTINGS preface rides out on this wake's Drain.
    private unsafe bool TrySetup()
    {
        long controlStreamId = _quicConnection.OpenUniStream();
        long qpackEncoderStreamId = _quicConnection.OpenUniStream();
        long qpackDecoderStreamId = _quicConnection.OpenUniStream();
        if (controlStreamId < 0 || qpackEncoderStreamId < 0 || qpackDecoderStreamId < 0)
        {
            // An ended connection opens none: its handshake failed, most often, which any client can bring about.
            if (!_quicConnection.IsClosed)
            {
                Console.Error.WriteLine("[ioxide.nghttp3] IOX-NGH3-005 failed to open control/QPACK uni streams");
            }
            return false;
        }

        // RFC 9114 3.1, for an engine with no ALPN allow list. Not once closed: a connection evicted
        // before its handshake finished reads as no protocol, and its transport already ended it.
        string? protocol = _quicConnection.NegotiatedProtocol;
        if (protocol != "h3" && !_quicConnection.IsClosed)
        {
            Console.Error.WriteLine($"[ioxide.nghttp3] IOX-NGH3-003 protocol error: negotiated '{protocol ?? "(none)"}', not h3");
            _peerCode = H3GeneralProtocolError;   // the caller's FailInternal keeps it: the first failure wins
            return false;
        }

        _self = GCHandle.Alloc(this);
        var callbacks = new Nghttp3.Callbacks
        {
            OnBeginHeaders    = &CallbackBeginHeaders,
            OnHeader          = &CallbackHeader,
            OnEndHeaders      = &CallbackEndHeaders,
            OnData            = &CallbackData,
            OnEndStream       = &CallbackEndStream,
            OnDeferredConsume = &CallbackDeferredConsume,
            OnReadBody = &CallbackReadBody,
            OnAbortStream = &CallbackAbortStream,
        };

        _nghttp3Handle = Nghttp3.ih3_server_new(callbacks, (void*)GCHandle.ToIntPtr(_self),
            (ulong)_options.QpackDynamicTableCapacity, (ulong)_options.QpackBlockedStreams);
        if (_nghttp3Handle == 0)
        {
            Console.Error.WriteLine("[ioxide.nghttp3] IOX-NGH3-004 engine init failed");
            return false;
        }

        int bindResult = Nghttp3.ih3_bind_streams(_nghttp3Handle, controlStreamId, qpackEncoderStreamId, qpackDecoderStreamId);
        if (bindResult != 0)
        {
            Console.Error.WriteLine($"[ioxide.nghttp3] IOX-NGH3-006 bind streams failed: {Nghttp3.StrError(bindResult)}");
            return false;
        }
        return true;
    }

    public void Dispose()
    {
        if (_nghttp3Handle != 0)
        {
            Nghttp3.ih3_free(_nghttp3Handle);
            _nghttp3Handle = 0;
        }
        if (_self.IsAllocated)
        {
            _self.Free();
        }
    }
}
