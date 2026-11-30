using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks.Sources;
using ioxide;
using ioxide.http2;

namespace Ioxide.Tests;

/// <summary>
/// A RunAsync begun on the thread pool over a pipe of another kind than ioxide's, given the connection's host (#685). It
/// writes its SETTINGS from there and waits for their flush, which a TCP pipe written from another thread hands to the
/// reactor, and the reactor completes on its own thread - but whether the stack's await goes on there depends on when:
///
/// - after the await has stored its continuation: on the reactor (the control);
/// - before the writing thread is back to await it ("off the reactor, the flush can complete before
///   FlushAsync returns", TcpConnectionPipeWriter): the await goes on at once, on the pool;
/// - while the await is storing its continuation: ManualResetValueTaskSourceCore (and Task) queue a
///   continuation that arrives after the completion to the thread pool, so it goes on there too.
///
/// The stack used to learn its reactor from the first read that completed there. In the last two timings that read was
/// made on the pool and completed there, the request being in already, so the request was parsed and dispatched there
/// with no reactor known to marshal to, and its handler's calls reached the transport beside the reactor's. Given its
/// host, the stack goes there after the flush however it completed. The pipe here makes each timing certain and passes
/// every other call through. Left alone, the races are lost often: the reactor completes a send within microseconds,
/// the moment the kernel has the bytes, while the pool thread is still unwinding and storing the continuations of the
/// stack's nested async methods, and any of them stored after the completion is queued to the pool. That is how
/// "h2 RunAsync begun on the thread pool (http2) ... (3 calls from elsewhere)" in OffReactorH2FixTests failed.
/// </summary>
internal static class OffReactorH2EarlyFlushTests
{
    public static void Register(Runner runner)
    {
        runner.Test("h2 RunAsync begun on the thread pool over a pipe around ours, given the connection's host (http2): control: its SETTINGS flush completed on the reactor once awaited, the request is read and dispatched there",
            () => ServeOne(FlushTiming.AfterAwait));

        runner.Test("h2 RunAsync begun on the thread pool over a pipe around ours, given the connection's host (http2): its SETTINGS flush completed by the reactor before the stack awaited it, the request is still read and dispatched on the reactor",
            () => ServeOne(FlushTiming.BeforeAwait));

        runner.Test("h2 RunAsync begun on the thread pool over a pipe around ours, given the connection's host (http2): its SETTINGS flush completed by the reactor while the stack was storing its await, the request is still read and dispatched on the reactor",
            () => ServeOne(FlushTiming.DuringAwait));
    }

    private enum FlushTiming
    {
        AfterAwait,
        BeforeAwait,
        DuringAwait,
    }

    private static void ServeOne(FlushTiming timing)
    {
        var pipes = new ConcurrentQueue<ProbePipe>();
        int port = TestServer.Start(async (reactor, conn) =>
        {
            try
            {
                var pipe = new ProbePipe(new TcpConnectionDualPipe(conn), reactor, timing);
                pipes.Enqueue(pipe);

                // Off the reactor, as a connection handler that awaited something another thread completed is,
                // and late enough that the client's preface and request are in the connection's receive queue.
                await Task.Delay(300).ConfigureAwait(false);

                await new Http2Connection(pipe, conn.RingHost).RunAsync(_ =>
                {
                    pipe.NoteDispatch();
                    return Http2Response.Text("ok");
                });
            }
            finally
            {
                conn.DecRef();
            }
        });

        string body = GetOnce(port);
        Assert.Equal("ok", body);

        ProbePipe served = pipes.Single(p => p.Dispatches > 0);
        Assert.True(served.TimingHeld, $"the SETTINGS flush completed {timing}, as the probe was to make it");
        Assert.True(served.DispatchedOnReactor,
            $"the request was dispatched on the reactor: it was dispatched on the thread pool, {served.ReadsOff} of the {served.ReadsOff + served.ReadsOn} reads after the SETTINGS flush made off the reactor");
        Assert.True(served.ReadsOff == 0, $"every read after the SETTINGS flush was made on the reactor: {served.ReadsOff} were made off it");
    }

    /// <summary>
    /// An h2c client with prior knowledge that sends its preface, SETTINGS and a GET in one write, then
    /// reads until stream 1 ends: the request is in before the server reads anything.
    /// </summary>
    private static string GetOnce(int port)
    {
        using var socket = new TcpClient();
        socket.Connect("127.0.0.1", port);
        socket.ReceiveTimeout = 10_000;
        NetworkStream stream = socket.GetStream();
        stream.Write([.. "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray(),
            0, 0, 0, 0x4, 0, 0, 0, 0, 0,
            .. Header(GetBlock.Length, 0x1, 0x5, 1), .. GetBlock]);

        var body = new List<byte>();
        byte[] header = new byte[9];
        while (true)
        {
            stream.ReadExactly(header);
            int length = (header[0] << 16) | (header[1] << 8) | header[2];
            int streamId = (int)(BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(5)) & 0x7FFFFFFF);
            byte[] payload = new byte[length];
            stream.ReadExactly(payload);

            if (header[3] == 0x7)
            {
                throw new Exception("the server sent GOAWAY before answering");
            }
            if (streamId == 1 && header[3] == 0x0)
            {
                body.AddRange(payload);
            }
            if (streamId == 1 && header[3] is 0x0 or 0x1 && (header[4] & 0x1) != 0)
            {
                return Encoding.ASCII.GetString(body.ToArray());
            }
        }
    }

    // :method GET, :scheme http, :path / and an :authority.
    private static readonly byte[] GetBlock = [0x82, 0x86, 0x84, 0x01, 9, .. "a.example"u8.ToArray()];

    private static byte[] Header(int length, byte type, byte flags, int streamId) =>
    [
        (byte)(length >> 16), (byte)(length >> 8), (byte)length, type, flags,
        (byte)(streamId >> 24), (byte)(streamId >> 16), (byte)(streamId >> 8), (byte)streamId,
    ];

    /// <summary>
    /// One connection's transport, every call passed through to ioxide's own pipe but the first flush,
    /// which completes with the timing asked for. Notes where each read after that flush is made, and
    /// where the request was dispatched.
    /// </summary>
    private sealed class ProbePipe : IDuplexPipe, IValueTaskSource<FlushResult>
    {
        private readonly Reactor _reactor;
        private readonly FlushTiming _timing;
        private int _firstFlush;
        private int _settingsOut;
        private int _readsOn;
        private int _readsOff;
        private int _dispatches;
        private int _dispatchedOff;
        private int _timingHeld;

        // The first flush, as the stack sees it.
        private ValueTask<FlushResult> _inner;
        private FlushResult _result;
        private int _status;   // 0 pending, 1 done

        public ProbePipe(IDuplexPipe inner, Reactor reactor, FlushTiming timing)
        {
            _reactor = reactor;
            _timing = timing;
            Input = new Reader(inner.Input, this);
            Output = new Writer(inner.Output, this);
        }

        public PipeReader Input { get; }
        public PipeWriter Output { get; }

        public int Dispatches => Volatile.Read(ref _dispatches);
        public bool DispatchedOnReactor => Volatile.Read(ref _dispatchedOff) == 0;
        public int ReadsOn => Volatile.Read(ref _readsOn);
        public int ReadsOff => Volatile.Read(ref _readsOff);
        public bool TimingHeld => Volatile.Read(ref _timingHeld) == 1;

        public void NoteDispatch()
        {
            Interlocked.Increment(ref _dispatches);
            if (!_reactor.OnReactorThread)
            {
                Interlocked.Increment(ref _dispatchedOff);
            }
        }

        private void NoteRead()
        {
            if (Volatile.Read(ref _settingsOut) == 0)
            {
                return;
            }
            if (_reactor.OnReactorThread)
            {
                Interlocked.Increment(ref _readsOn);
            }
            else
            {
                Interlocked.Increment(ref _readsOff);
            }
        }

        private ValueTask<FlushResult> Flush(ValueTask<FlushResult> pending)
        {
            // The stack's first flush, made off the reactor, is its SETTINGS; each connection, the harness's listen probe too, has its own probe.
            if (Interlocked.Exchange(ref _firstFlush, 1) != 0 || _reactor.OnReactorThread)
            {
                return pending;
            }

            _inner = pending;
            if (_timing == FlushTiming.BeforeAwait)
            {
                // What the reactor does when it takes the flush and sends it before this thread is back to await it.
                bool done = SpinWait.SpinUntil(() => pending.IsCompleted, 10_000);
                Volatile.Write(ref _timingHeld, done ? 1 : 0);
                Volatile.Write(ref _settingsOut, 1);
                return pending;
            }
            return new ValueTask<FlushResult>(this, 0);
        }

        ValueTaskSourceStatus IValueTaskSource<FlushResult>.GetStatus(short token)
            => Volatile.Read(ref _status) == 1 ? ValueTaskSourceStatus.Succeeded : ValueTaskSourceStatus.Pending;

        FlushResult IValueTaskSource<FlushResult>.GetResult(short token) => _result;

        void IValueTaskSource<FlushResult>.OnCompleted(Action<object?> continuation, object? state, short token,
            ValueTaskSourceOnCompletedFlags flags)
        {
            if (_timing == FlushTiming.DuringAwait)
            {
                // The completion lands between the await's check and the continuation being stored: the reactor completes the
                // flush now, and the continuation, arriving after it, is queued to the pool, as ManualResetValueTaskSourceCore does.
                bool done = SpinWait.SpinUntil(() => _inner.IsCompleted, 10_000);
                _result = _inner.Result;
                Volatile.Write(ref _status, 1);
                Volatile.Write(ref _timingHeld, done ? 1 : 0);
                Volatile.Write(ref _settingsOut, 1);
                ThreadPool.UnsafeQueueUserWorkItem(continuation, state, preferLocal: true);
                return;
            }

            // The control: the continuation is stored, and the flush completes on the reactor afterwards.
            _ = CompleteOnReactorAsync(continuation, state);
        }

        // Late, too: the stack's own async methods store continuations on each other as the thread that flushed unwinds, and a
        // completion that overtakes one of those sends what follows to the pool all the same (RunCoreAsync awaits the write
        // pump, which awaits this). By 50 ms that thread has long stored all it was going to.
        private async Task CompleteOnReactorAsync(Action<object?> continuation, object? state)
        {
            FlushResult flushed = await _inner;
            await Task.Delay(50);
            await new ReactorSwitch(_reactor);
            _result = flushed;
            Volatile.Write(ref _status, 1);
            Volatile.Write(ref _timingHeld, 1);
            Volatile.Write(ref _settingsOut, 1);
            continuation(state);
        }

        private sealed class Reader(PipeReader inner, ProbePipe owner) : PipeReader
        {
            public override ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
            {
                owner.NoteRead();
                return inner.ReadAsync(cancellationToken);
            }

            public override bool TryRead(out ReadResult result)
            {
                owner.NoteRead();
                return inner.TryRead(out result);
            }

            public override void AdvanceTo(SequencePosition consumed) => inner.AdvanceTo(consumed);
            public override void AdvanceTo(SequencePosition consumed, SequencePosition examined) => inner.AdvanceTo(consumed, examined);
            public override void CancelPendingRead() => inner.CancelPendingRead();
            public override void Complete(Exception? exception = null) => inner.Complete(exception);
        }

        private sealed class Writer(PipeWriter inner, ProbePipe owner) : PipeWriter
        {
            public override Span<byte> GetSpan(int sizeHint = 0) => inner.GetSpan(sizeHint);
            public override Memory<byte> GetMemory(int sizeHint = 0) => inner.GetMemory(sizeHint);
            public override void Advance(int bytes) => inner.Advance(bytes);
            public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default) => owner.Flush(inner.FlushAsync(cancellationToken));
            public override void CancelPendingFlush() => inner.CancelPendingFlush();
            public override void Complete(Exception? exception = null) => inner.Complete(exception);
        }
    }
}
