using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using ioxide.tls;

namespace ioxide.http2;

/// <summary>
/// Serves HTTP/2 over one accepted <see cref="TcpConnection"/>, in managed code end to end: frames,
/// HPACK and flow control are all here, with no native library involved.
///
/// <code>
/// reactor.TcpHandle = conn =>
///     new Http2Connection(conn).RunAsync(request => Http2Response.Text("hello"));
/// </code>
///
/// <c>RunAsync</c> serves it, and the handler's parameters choose both directions: one that
/// returns a response answers whole, one given an <see cref="Http2ResponseWriter"/> streams it;
/// one given an <see cref="Http2BodyReader"/> runs at the HEADERS and pulls the body as it arrives,
/// one without gets it whole in <see cref="Http2Request.Body"/>.
///
/// ioxide's HTTP/2: framing, HPACK and flow control in C#, with no native code.
///
/// It speaks to an <see cref="IDuplexPipe"/> and knows nothing about TLS: hand it a
/// <c>TcpConnectionDualPipe</c> for h2c or a <c>TlsConnectionDualPipe</c> for h2 over TLS, and the
/// protocol code is identical either way.
///
/// Given the connection or one of ioxide's two pipes, it keeps the connection's keep-alive limit
/// (<see cref="TcpOptions.MaxRequestsPerConnection"/>, <see cref="TcpOptions.MaxConnectionAgeMs"/>). Each stream counts
/// as a request, and at the last the connection shuts down as RFC 9113 6.8 asks: a GOAWAY that names no stream yet, then
/// a PING. The streams the client opens until it answers the PING are served, its ACK draws a GOAWAY naming the last of
/// them, one opened after that is refused, and the connection closes once they are done. A client that never answers
/// the PING is served on, as without a limit, until it closes the connection or <c>TcpOptions.ReadTimeoutMs</c> finds
/// it quiet.
///
/// Given the connection, or a pipe that says its host (<see cref="IRingHostedPipe"/>: ioxide's two pipes, and a
/// wrapper that passes theirs through), it follows the connection to whichever reactor that is on
/// (<c>TcpOptions.Rebalance</c>). Over any other pipe it is served on the host it is given, and given the
/// connection's <c>RingHost</c> follows it the same way; given none, it stays on the reactor <c>RunAsync</c> is
/// called on, or called off every reactor on the first one a read of it completes on, and its connection has to be
/// pinned (<c>TcpConnection.Pinned</c>).
/// </summary>
/// <remarks>
/// Called on the reactor that serves it: <c>RunAsync</c> may be called anywhere once the stack knows its
/// host - given the connection, a pipe that says its host, or a host - and the response writers and body
/// readers it hands its handlers from any thread.
/// </remarks>
public sealed partial class Http2Connection : IDisposable
{
    private readonly IDuplexPipe _pipe;
    private readonly Http2Options _options;
    private readonly HpackDecoder _decoder;

    // Inbound bytes accumulate here because a frame can straddle recv buffers - the ring hands out
    // whatever the kernel filled, which has nothing to do with frame boundaries.
    private byte[] _inbound = [];
    private int _inboundUsed;

    // Scratch for one header block's decoded literals. Reused per block; the request arena copies
    // out of it, so nothing here outlives the decode.
    private byte[] _headerScratch = new byte[16 * 1024];

    private readonly Dictionary<int, PendingRequest> _streams = new();
    private readonly Queue<PendingRequest> _ready = new();

    // Retired requests, kept for the next stream; capped, so a burst leaves little on an idle connection.
    private readonly Stack<PendingRequest> _pendingPool = new();
    private const int MaxPooledRequests = 32;

    // Readers whose parked ReadAsync has something to hand over. Collected during parsing and
    // fired once it has unwound, so a resumed handler cannot re-enter the parser mid-frame.
    private readonly List<Http2BodyReader> _bodyWakes = [];

    // The header block of a stream refused for exceeding MaxConcurrentStreams, or of trailers:
    // decoded to keep HPACK in step with the peer, then thrown away. A block cannot interleave
    // with another stream's frames, so one of these is enough.
    private readonly PendingRequest _discardBlock = new();

    // What a new stream whose block is discarded is reset with once that block is decoded:
    // REFUSED_STREAM past the concurrency limit, PROTOCOL_ERROR for one refused as malformed.
    private uint _discardReset = Http2Error.RefusedStream;

    // The block discarded is trailers of a request with a body reader, and whether its HEADERS ended the stream.
    private bool _discardTrailers;
    private bool _discardEndsStream;

    // The stream whose header block is still open, or 0.
    private int _headerBlockStream;

    // The highest stream id the client has opened, refused ones included; a HEADERS at or below it
    // opens nothing (RFC 9113 5.1.1).
    private int _highestStream;

    // Streams closed lately, and how, for the frames that still arrive on them (RFC 9113 5.1): each an
    // id with its ClosedBy kind above it. A ring, the newest over the oldest, so it is bounded whatever
    // the peer does, and looked up only for a frame on a stream that is not open. RFC 9113 5.1 lets a
    // receiver limit how long it remembers a stream it reset, and a stream past the ring is treated
    // as one this side reset: its DATA and HEADERS are dropped, so a client whose frames were simply
    // late is never refused for them.
    private readonly long[] _closedStreams = new long[ClosedStreamMemory];
    private int _closedNext;
    private const int ClosedStreamMemory = 128;
    private const int ClosedByPeer = 1, ClosedByPeerReset = 2, ClosedByUs = 3;

    // Ranges of ids the client skipped as it opened higher ones, so never opened: HEADERS on one is an
    // unexpected stream id (RFC 9113 5.1.1). A ring of the latest, packed low id over high id; a
    // client that skips more often than it holds is let off rather than refused.
    private readonly long[] _skippedStreams = new long[SkippedRanges];
    private int _skippedNext;
    private const int SkippedRanges = 16;

    // The handler takes a body reader: a request is dispatched at END_HEADERS, its body to follow.
    private bool _streamBodies;

    private bool _prefaceSeen;
    private bool _disposed;
    private bool _failed;

    // The client has sent GOAWAY(NO_ERROR), or the keep-alive limit's PING came back (HandlePing): new streams are
    // refused, and the connection closes once those open are done.
    private bool _goingAway;

    // The connection beneath ioxide's own pipes, which counts each stream toward its keep-alive limit
    // (TcpConnection.CountRequest). Null over a pipe of another kind.
    private readonly TcpConnection? _connection;

    // The keep-alive limit is reached: its GOAWAY naming no stream and its PING are out (GoAwayAtLimit), and the PING's
    // ACK names the last stream (HandlePing).
    private bool _limitReached;

    // The last stream, named as the keep-alive limit's PING came back: no later GOAWAY names one past it (RFC 9113 6.8).
    private int _lastStream = int.MaxValue;

    // That close (CloseIfDrained): the stack completes its output once the pump has sent our GOAWAY (EndTurn), and until
    // then the read loop reads on, dropping what it reads (RunAsync).
    private bool _completeWhenSent;
    private bool _readToClose;

    // The output is completed: the end of the writing, not a fault (EndTurn).
    private bool _outputCompleted;

    // The peer's flow-control windows, as WE must respect them when sending. 65535 until its
    // SETTINGS say otherwise, which is the RFC's default rather than a guess.
    private int _peerConnectionWindow = 65535;
    private int _peerInitialStreamWindow = 65535;
    private int _peerMaxFrameSize = 16384;

    // RFC 9113 6.9.1 and 6.9.2: the largest window there is, and the one every window starts at.
    private const int MaxWindow = int.MaxValue;
    private const int DefaultWindow = 65535;

    // What the peer may still send on the connection: opened to MaxWindow by the preface, charged by every DATA frame.
    private int _receiveWindow = DefaultWindow;

    // A new stream's receive window: InitialWindowSize, but no less than the 65535 a peer uses until it has our SETTINGS.
    private int _initialStreamWindow;

    // What a stream consumes before it is credited: a quarter of its window, but at most the 65,535 a peer counts until it applies our SETTINGS, so any window it counts holds a step.
    private readonly int _creditStep;

    // Where the stack is served. A pipe that says its host (IRingHostedPipe: ioxide's own, or one around them that passes
    // it through) is served there, and that host follows its connection from reactor to reactor (TcpOptions.Rebalance).
    // Over a pipe of another kind: the host the caller gave, else the reactor RunAsync was called on, else the first
    // reactor a read completes on (LearnHost), or none, as over a test pipe.
    private IRingHost? _host;

    // One warning a process for a stack that had to learn its reactor from a read (LearnHost): it is the application's to
    // fix, once, however many connections it serves that way.
    private static int _hostLearnedReported;

    /// <summary>
    /// Where this connection is served: the pipe's host, which follows its connection from reactor to reactor, or over any
    /// other pipe the host it was given, else the reactor the serving began on. <c>await new ReactorSwitch(Host)</c> gets
    /// back there from wherever.
    /// </summary>
    internal IRingHost? Host => _host;

    internal bool OffReactor => _host is { OnReactorThread: false };

    /// <summary>
    /// Serve over an already-chosen transport. The pipe is the caller's to dispose. A pipe that says its host
    /// (<see cref="IRingHostedPipe"/>), as ioxide's two do, is served there. Over a pipe of another kind the stack is served
    /// on the reactor <c>RunAsync</c> is called on: one called elsewhere is given its host
    /// (<see cref="Http2Connection(IDuplexPipe, IRingHost, Http2Options)"/>).
    /// </summary>
    public Http2Connection(IDuplexPipe pipe, Http2Options? options = null)
    {
        _pipe = pipe;
        _host = (pipe as IRingHostedPipe)?.RingHost;
        _connection = (pipe as TcpConnectionDualPipe)?.Connection ?? (pipe as TlsConnectionDualPipe)?.Connection;
        _options = options ?? new Http2Options();
        _decoder = new HpackDecoder();
        _initialStreamWindow = Math.Max(_options.InitialWindowSize, DefaultWindow);
        _creditStep = Math.Clamp(_options.InitialWindowSize / 4, 1, DefaultWindow);
    }

    /// <summary>
    /// Serve over a pipe that doesn't say its host (<see cref="IRingHostedPipe"/>), on <paramref name="host"/>, wherever
    /// <c>RunAsync</c> is called and the pipe completes: called elsewhere, the stack goes there once its SETTINGS are out,
    /// before its first read, and what a handler calls from another thread is marshalled there. Given the connection's
    /// <see cref="TcpConnection.RingHost"/>, it follows the connection from reactor to reactor as over ioxide's pipes;
    /// given a <see cref="Reactor"/>, it stays there, and the connection has to be pinned (<c>TcpConnection.Pinned</c>).
    /// The pipe is the caller's to dispose.
    /// </summary>
    /// <remarks>
    /// Without a host, a stack over such a pipe is served on the reactor <c>RunAsync</c> is called on. Called on the thread
    /// pool, as after an await another thread completed, it takes the first reactor a read of it completes on, and what it
    /// read and dispatched before then ran off that reactor, unmarshalled: when the request is already in, the first read
    /// is often made and completed on the pool. It says so on stderr, once a process. An application whose pipe runs over
    /// a <see cref="TcpConnection"/> gives the connection's host here, or calls <c>RunAsync</c> on its reactor, or passes
    /// <see cref="IRingHostedPipe"/> through from ioxide's pipe. Given a pipe that says its host, as ioxide's own pipes do,
    /// the stack follows that pipe's connection whatever host it is given.
    ///
    /// After a graceful GOAWAY the stack ends its writing by completing the pipe's output once its own GOAWAY is out,
    /// unless the client has gone first. Over ioxide's own pipes that is a FIN after what was sent, over TLS behind a
    /// close_notify; a wrapper passes Complete through to ioxide's writer for it.
    ///
    /// <c>RunAsync</c> returns normally when the connection fails too: a protocol error (which a GOAWAY with its code
    /// reports to the client first), a client's fatal alert, a reset. The failure is not passed to the pipe's output, so a
    /// TLS pipe disposed after it ends with a close_notify, as after a clean end.
    /// </remarks>
    public Http2Connection(IDuplexPipe pipe, IRingHost host, Http2Options? options = null)
        : this(pipe, options)
    {
        ArgumentNullException.ThrowIfNull(host);
        _host ??= host;   // a pipe that says its host is served there whatever host it is given
    }

    /// <summary>Convenience for cleartext h2c: wraps the connection in its own duplex pipe.</summary>
    public Http2Connection(TcpConnection connection, Http2Options? options = null)
        : this(new TcpConnectionDualPipe(connection), options)
    {
    }

    /// <summary>True once the connection can serve no more.</summary>
    public bool IsBroken => _failed || _disposed;

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;

        foreach (PendingRequest pending in _streams.Values)
        {
            pending.Abort();   // a dispatched handler may still be running on it
        }
        _streams.Clear();

        foreach (PendingRequest pending in _ready)
        {
            pending.Dispose();   // never dispatched: no handler will retire it
        }
        _ready.Clear();
        _responseWindows.Clear();

        if (_inbound.Length > 0)
        {
            ArrayPool<byte>.Shared.Return(_inbound);
            _inbound = [];
        }

        if (_queued.Length > 0)
        {
            ArrayPool<byte>.Shared.Return(_queued);
            _queued = [];
        }
        _queuedUsed = 0;
        _queuedData = 0;

        // A writer parked on its turn of the write pump has to wake into IsBroken, not hang: the
        // flush that would have completed its turn is never coming.
        Wake(TakeTurn(), PeerGone);

        // Last: a handler parked on its body resumes into its end once everything above is released.
        FireBodyWakes();
    }

    /// <summary>Serve until the peer goes away, answering each request with <paramref name="handler"/>
    /// once it has arrived whole, body in <see cref="Http2Request.Body"/>.</summary>
    public Task RunAsync(Func<Http2Request, Http2Response> handler)
        => RunAsync(request => new ValueTask<Http2Response>(handler(request)));

    /// <summary>Serve until the peer goes away, with an asynchronous handler.</summary>
    public Task RunAsync(Func<Http2Request, ValueTask<Http2Response>> handler)
        => RunCoreAsync(() => DispatchBuffered(handler));

    /// <summary>
    /// Serve until the peer goes away, dispatching each request as soon as its HEADERS are in: the
    /// handler pulls the body through its <see cref="Http2BodyReader"/> while it still arrives,
    /// instead of finding it assembled in <see cref="Http2Request.Body"/>.
    ///
    /// The trade is what memory is bound by. A whole body is held whole, which suits ordinary
    /// requests and not hostile uploads; a streamed one holds one flow-control window, because
    /// credit is only returned to the peer as the handler reads.
    /// </summary>
    public Task RunAsync(Func<Http2Request, Http2BodyReader, ValueTask<Http2Response>> handler)
    {
        _streamBodies = true;
        Func<Http2Request, ValueTask<Http2Response>> buffered = request => handler(request, request.BodyReader!);
        return RunCoreAsync(() => DispatchBuffered(buffered));
    }

    // The one serving loop. Each entry point hands it the dispatch for its response mode, run once
    // per read pass.
    private async Task RunCoreAsync(Action dispatch)
    {
        Reactor? calledOn = Reactor.Current;
        _host ??= calledOn;   // over a pipe of another kind given no host: the reactor it is called on, if any

        try
        {
            // Our SETTINGS go out first; a peer that opened with the preface and a request is
            // already waiting on them.
            WriteSettings();
            CreditConnection(MaxWindow - DefaultWindow);   // SETTINGS size streams only; this opens the connection (RFC 9113 6.9.2)

            if (calledOn is null || OffReactor)
            {
                // Begun anywhere but on its host it waits for this flush, then goes there, so its first read is made there.
                // The reactor can send the flush before the await looks, or while it stores its continuation, which .NET
                // then queues to the thread pool: either way the await goes on on the pool.
                await FlushAsync();
                if (OffReactor)
                {
                    await new ReactorSwitch(Host);
                }
            }
            else
            {
                await FlushPassAsync();
            }

            bool ended = false;   // the read side ended: the client's close, ReadTimeoutMs, an abort or a stop
            while (!IsBroken)
            {
                ReadResult read = await _pipe.Input.ReadAsync();
                if (_host is null)
                {
                    LearnHost();   // over a pipe of another kind, begun off every reactor and given no host
                }
                if (OffReactor)   // a pipe may complete its read elsewhere: a default Pipe on the thread pool
                {
                    await new ReactorSwitch(Host);
                }

                bool received = Accumulate(read.Buffer);
                _pipe.Input.AdvanceTo(read.Buffer.End);

                if (received)
                {
                    // A streamed writer that finishes inside this window needs no write of its own:
                    // the flush below carries it out together with every other response the pass
                    // produced.
                    _passFlushPending = true;
                    ParseAvailable();
                    dispatch();

                    // Body chunks reach their handlers here, inside the pass: the WINDOW_UPDATEs a
                    // read stages then ride the same flush as everything else, so credit gets back
                    // to the peer without a write of its own.
                    FireBodyWakes();

                    // After either side's GOAWAY, this pass may have ended the last of the client's streams, or it had none.
                    if (_goingAway)
                    {
                        CloseIfDrained();
                    }

                    _passFlushPending = false;
                    await FlushPassAsync();
                }

                if (read.IsCompleted || read.IsCanceled)
                {
                    ended = true;
                    break;
                }
            }

            // After our GOAWAY, what the client sends, credit for what it reads above all, is read and dropped until the
            // output is completed (_writeDead, as EndTurn completes it). Left unread, over ioxide's pipes it would fill the
            // connection's receive queue to its pause (RecvQueuePauseAt), which pauses its recv, and the credit for the
            // answers' tail would never be read. The completion ends the loop at the client's next frame, or its close:
            // over ioxide's pipes the handler then returns, and the reactor drops what the client sends from there and
            // closes the connection ReadTimeoutMs after the FIN, unless the client closes first (the release).
            while (_readToClose && !ended && !_disposed && !_writeDead)
            {
                ReadResult read = await _pipe.Input.ReadAsync();
                if (OffReactor)
                {
                    await new ReactorSwitch(Host);
                }
                _pipe.Input.AdvanceTo(read.Buffer.End);
                ended = read.IsCompleted || read.IsCanceled;
            }

            // What the loop queued behind a flush, a GOAWAY among it, goes out before the teardown.
            if (_flushing && !_writeDead && !_disposed)
            {
                await AwaitTurn(new TurnWaiter());
            }
        }
        catch (Exception)
        {
            // A malformed peer is not a server fault. Nothing here is recoverable - HPACK in
            // particular has no resync point once the tables diverge.
            _failed = true;
        }
        finally
        {
            _ = TearDownAsync();
        }
    }

    // Over a pipe of another kind, begun off every reactor and given no host: the stack takes the first reactor a read
    // completes on, as it always has. Until then it ran off every reactor, unmarshalled, and a read made from the pool with
    // the request already in completes there: only the application can rule that out, by giving the stack its host, so it
    // is told, once a process.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void LearnHost()
    {
        if (Reactor.Current is not { } reactor)
        {
            return;
        }

        _host = reactor;
        if (Interlocked.Exchange(ref _hostLearnedReported, 1) == 0)
        {
            Console.Error.WriteLine(
                "[ioxide.http2] IOX-H2-001 RunAsync was begun off the reactor over a pipe that says no host, with none given: the "
                + "stack took the reactor a read of it completed on, and what came before ran off it, unmarshalled. Give "
                + "it the connection's host, new Http2Connection(pipe, conn.RingHost), or have the pipe pass ioxide's "
                + "pipe's host through (IRingHostedPipe).");
        }
    }

    // A transport read that faults ends the loop on the thread that completed it, which over a pipe completing
    // elsewhere is not the reactor: the teardown is the reactor's.
    private async Task TearDownAsync()
    {
        try
        {
            await new ReactorSwitch(Host);
        }
        catch (ObjectDisposedException)
        {
            // The reactor has stopped, so nothing races the teardown: it goes on here.
        }

        Dispose();

        // A writer parked on flow-control credit will never be woken by a dead connection. After
        // Dispose, so it wakes into IsBroken: a clean close breaks nothing first, and a writer
        // woken before it finds no credit and parks again for good.
        ReleaseAllCreditWaiters();
    }

    // Copy into the accumulator, because a frame can straddle segments AND reads, and the parser
    // wants one contiguous view. The pipe's memory is only valid until AdvanceTo.
    private bool Accumulate(in ReadOnlySequence<byte> buffer)
    {
        bool any = false;

        foreach (ReadOnlyMemory<byte> segment in buffer)
        {
            if (segment.Length > 0)
            {
                Append(segment.Span);
                any = true;
            }
        }

        return any;
    }

    private void Append(ReadOnlySpan<byte> data)
    {
        if (_inbound.Length - _inboundUsed < data.Length)
        {
            long size = Math.Max(16 * 1024, (long)_inbound.Length * 2);
            while (size < (long)_inboundUsed + data.Length)
            {
                size *= 2;
            }

            byte[] grown = ArrayPool<byte>.Shared.Rent((int)Math.Min(size, Array.MaxLength));
            _inbound.AsSpan(0, _inboundUsed).CopyTo(grown);
            if (_inbound.Length > 0)
            {
                ArrayPool<byte>.Shared.Return(_inbound);
            }
            _inbound = grown;
        }

        data.CopyTo(_inbound.AsSpan(_inboundUsed));
        _inboundUsed += data.Length;
    }

    private void DispatchBuffered(Func<Http2Request, ValueTask<Http2Response>> handler)
    {
        while (_ready.TryDequeue(out PendingRequest? pending))
        {
            Http2Request request = pending.Freeze();
            ValueTask<Http2Response> inFlight;

            try
            {
                inFlight = handler(request);
            }
            catch (Exception exception)
            {
                // A synchronous handler throws before there is a task. It gets what a faulted task
                // gets, a 500 on its own stream, rather than taking the connection down.
                inFlight = ValueTask.FromException<Http2Response>(exception);
            }

            // Answered synchronously, which nearly every handler does. Stay inline: this response
            // is staged in time for the pass flush, so it still leaves with every other one, and
            // there is no Task to allocate.
            if (inFlight.IsCompletedSuccessfully)
            {
                Http2Response response = inFlight.Result;
                try
                {
                    WriteResponse(pending.StreamId, response);
                }
                catch (NullReferenceException exception) when (response is null)
                {
                    // A null answer throws before anything is staged; anything else may tear a frame, so it ends the connection.
                    AnswerFault(request, pending.StreamId, exception);
                }
                finally
                {
                    RetireStream(pending);
                }
                continue;
            }

            // It parked - a database, an upstream, a disk. Awaiting here would hold every OTHER
            // stream on this connection behind it, including responses already staged and ready to
            // go, because they all share this one dispatch loop and one TCP connection. So it
            // finishes on its own and writes its own bytes when it does.
            _ = CompleteBufferedAsync(inFlight, request, pending);
        }
    }

    /// <summary>
    /// The tail of a handler that parked. Nothing is awaiting this, so everything the dispatch loop
    /// would have done afterwards has to happen here instead - retiring the request, and writing,
    /// since the pass flush has long gone by. Forgetting that tail in the streamed path is what
    /// leaked 20 GB.
    /// </summary>
    private async Task CompleteBufferedAsync(ValueTask<Http2Response> inFlight, Http2Request request, PendingRequest pending)
    {
        try
        {
            Http2Response response = await inFlight;
            await new ReactorSwitch(Host);   // back on the reactor, wherever the handler finished
            WriteResponse(pending.StreamId, response);
        }
        catch (Exception exception)
        {
            await new ReactorSwitch(Host);
            // Nobody can observe this task, so an escaping exception would vanish silently and the
            // peer would wait on a stream that is never coming.
            AnswerFault(request, pending.StreamId, exception);
        }
        finally
        {
            RetireStream(pending);
            await MaybeFlushAsync();
        }
    }

    // A handler that threw, or answered with a response that cannot be written, gets a 500 on its own stream.
    private void AnswerFault(Http2Request request, int streamId, Exception exception)
    {
        ReportHandlerFault(request, exception);
        if (!IsBroken)
        {
            WriteResponse(streamId, new Http2Response { Status = 500 });
        }
    }

    /// <summary>
    /// A handler threw: the host's <see cref="Http2Options.OnHandlerFault"/> is told, or without one
    /// stderr is, as it always was. On the reactor, before the request is ended.
    /// </summary>
    private void ReportHandlerFault(Http2Request request, Exception exception)
    {
        Action<Http2Request, Exception>? onFault = _options.OnHandlerFault;
        if (onFault is null)
        {
            Console.Error.WriteLine($"[ioxide.http2] IOX-H2-002 request handler faulted: {exception.GetBaseException().Message}");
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
    /// Done with a stream. The buffered path already took it out of <c>_streams</c> when it became
    /// ready; a streamed request is still in there, because DATA frames were arriving the whole
    /// time the handler ran. Once per dispatched request: it goes back for the next stream.
    /// A request still arriving is then reset with NO_ERROR, which stops its upload and leaves the client the response (RFC 9113 8.1).
    /// </summary>
    private void RetireStream(PendingRequest pending)
    {
        // Every reset takes the stream out of _streams; short of one, a streamed writer has staged END_STREAM.
        bool live = _streams.Remove(pending.StreamId) && !IsBroken;

        // A buffered rest parked on credit keeps its window: its END_STREAM is still to go.
        bool reset = live && !pending.RequestEnded && !_responseWindows.ContainsKey(pending.StreamId);

        if (reset)
        {
            ResetStream(pending.StreamId, Http2Error.NoError);
        }
        else if (live)
        {
            // Its END_STREAM is in, or, behind a buffered rest parked on credit, the upload is dropped until the rest's own reset.
            RememberClosed(pending.StreamId, pending.RequestEnded ? ClosedByPeer : ClosedByUs);
        }

        Recycle(pending);

        // Outside a pass nothing else would write the reset; a flush already running carries it.
        if (reset && !_passFlushPending && !_flushing)
        {
            _ = FlushDetachedAsync();
        }

        if (_goingAway)
        {
            CloseIfDrained();   // this may have been the last stream the client waits on
        }
    }

    /// <summary>
    /// After the client's GOAWAY(NO_ERROR), or the ACK of the keep-alive limit's PING: once none of the client's
    /// streams is left, none arriving and none being answered, the connection closes. A GOAWAY of ours goes first, as
    /// RFC 9113 6.8 asks of a receiver with no more use for the connection, and its last stream is the highest the
    /// client opened, up to the one named at that ACK.
    /// </summary>
    private void CloseIfDrained()
    {
        // A request has its response window from the moment it is ready, so _responseWindows covers _ready too.
        if (IsBroken || _streams.Count > 0 || _responseWindows.Count > 0)
        {
            return;
        }

        GoAway(Http2Error.NoError);

        // Once the GOAWAY is sent, behind every answer queued before it, the stack completes its output (EndTurn): the pipe
        // ends the writing, which over ioxide's pipes is a FIN, and over TLS a close_notify before it. The read loop reads
        // on until then (RunAsync), inside a read pass or outside one. Outside a pass nothing else writes the GOAWAY, so
        // its flush starts here.
        _completeWhenSent = true;
        _readToClose = true;
        if (!_passFlushPending && !_flushing)
        {
            _ = FlushDetachedAsync();
        }
    }

    private void RememberClosed(int streamId, int how)
    {
        _closedStreams[_closedNext] = ((long)how << 32) | (uint)streamId;
        _closedNext = (_closedNext + 1) % ClosedStreamMemory;
    }

    // ClosedByUs wins: once this side has reset a stream, whatever follows is dropped, whoever ended it
    // first. Then the peer's reset over its END_STREAM. Zero for a stream past the ring, or never opened.
    private int ClosedHow(int streamId)
    {
        ReadOnlySpan<long> closed = _closedStreams;
        for (int how = ClosedByUs; how >= ClosedByPeer; how--)
        {
            if (closed.Contains(((long)how << 32) | (uint)streamId))
            {
                return how;
            }
        }
        return 0;
    }

    // A new stream: every id the client skipped to reach it is one it can never open (RFC 9113 5.1.1).
    private void OpenStreamId(int streamId)
    {
        int next = _highestStream == 0 ? 1 : _highestStream + 2;
        if (streamId > next)
        {
            _skippedStreams[_skippedNext] = ((long)next << 32) | (uint)(streamId - 2);
            _skippedNext = (_skippedNext + 1) % SkippedRanges;
        }
        _highestStream = streamId;
    }

    private bool NeverOpened(int streamId)
    {
        foreach (long range in _skippedStreams)
        {
            if (range != 0 && streamId >= (int)(range >> 32) && streamId <= (int)range)
            {
                return true;
            }
        }
        return false;
    }

    // RFC 9113 5.1.1: a stream the client has not opened yet, or one only a server could, which this one never does.
    private bool IsIdle(int streamId) => streamId > _highestStream || (streamId & 1) == 0;

    // Kept unless the pool is full or a peer's header lines grew its lists; only the reactor rents.
    private void Recycle(PendingRequest pending)
    {
        pending.Dispose();
        if (_pendingPool.Count < MaxPooledRequests && pending.IsSmall && !OffReactor)
        {
            _pendingPool.Push(pending);
        }
    }

    // Ended before its request did: without a body reader it was never dispatched; with one, its handler retires it.
    private void Discard(PendingRequest pending)
    {
        if (pending.BodyReader is null)
        {
            Recycle(pending);
        }
        else
        {
            pending.Abort();
        }
    }

    // Opens at what the peer's SETTINGS advertised, not at the RFC default. Streams are created
    // long after those SETTINGS arrive, so starting at 65535 and waiting for a WINDOW_UPDATE means
    // waiting for one the peer has no reason to send - it believes we still have its whole window.
    // That stalls any response longer than 65535 bytes.
    private PendingRequest RentPending(int streamId)
    {
        PendingRequest pending = _pendingPool.TryPop(out PendingRequest? pooled) ? pooled : new PendingRequest();
        pending.StreamId = streamId;
        pending.SendWindow = _peerInitialStreamWindow;
        pending.ReceiveWindow = _initialStreamWindow;
        return pending;
    }

    /// <summary>A chunk was read: its stream alone is credited once a step is consumed, as the connection was charged for it on arrival.</summary>
    internal void CreditBody(int streamId)
    {
        if (IsBroken || !_streams.TryGetValue(streamId, out PendingRequest? pending) || pending.RequestEnded)
        {
            return;
        }

        if (CreditConsumed(pending))
        {
            FlushCredit();
        }
    }

    // Received and not yet credited, less what the reader still holds: the window is what bounds the unread bytes, so they are never credited.
    private bool CreditConsumed(PendingRequest pending)
    {
        int consumed = _initialStreamWindow - pending.ReceiveWindow - (pending.BodyReader?.Unread ?? 0);
        if (consumed < _creditStep)
        {
            return false;
        }

        CreditStream(pending, consumed);
        return true;
    }

    // Every WINDOW_UPDATE the server sends goes through these two, which add back exactly what they grant.
    private void CreditStream(PendingRequest pending, int increment)
    {
        pending.ReceiveWindow += increment;
        WriteWindowUpdate(pending.StreamId, increment);
    }

    private void CreditConnection(int increment)
    {
        _receiveWindow += increment;
        WriteWindowUpdate(0, increment);
    }

    // Outside a pass nothing else writes this credit, and a peer out of window sends nothing that
    // would start one. A flush already running carries whatever was queued behind it.
    private void FlushCredit()
    {
        if (!_passFlushPending && !_flushing)
        {
            _ = FlushDetachedAsync();
        }
    }

    private async Task FlushDetachedAsync()
    {
        try
        {
            await FlushAsync();
        }
        catch
        {
            // FlushAsync has already marked the connection broken; the read loop sees it.
        }
    }

    /// <summary>A reader has something for a parked ReadAsync; wake it once the parser is done.</summary>
    internal void NoteBodyWake(Http2BodyReader reader)
    {
        if (!_bodyWakes.Contains(reader))
        {
            _bodyWakes.Add(reader);
        }
    }

    private void FireBodyWakes()
    {
        if (_bodyWakes.Count == 0)
        {
            return;
        }

        // Snapshot-and-clear: a resumed handler reads again, which can land another wake here, and
        // the list must not be mutated while it is being walked.
        Http2BodyReader[] wakes = _bodyWakes.ToArray();
        _bodyWakes.Clear();

        foreach (Http2BodyReader reader in wakes)
        {
            reader.FireIfReady();
        }
    }
}
