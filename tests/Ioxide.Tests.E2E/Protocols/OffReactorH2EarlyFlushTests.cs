using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using System.Threading.Tasks.Sources;
using ioxide;
using ioxide.http2;
using ioxide.timer;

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
///   continuation that arrives after the completion to the thread pool, so it goes on there too;
/// - after the await has stored it, but with the rest of the write pump run on the reactor before the thread that began
///   RunAsync is back to await the pump: that await, RunCoreAsync's, goes on at once, on the pool.
///
/// The stack used to learn its reactor from the first read that completed there. In the second and third timings that
/// read was made on the pool and completed there, the request being in already, so the request was parsed and dispatched
/// there with no reactor known to marshal to, and its handler's calls reached the transport beside the reactor's. Given
/// its host, the stack goes there after the flush however it completed. The pipe here makes each timing certain and
/// passes every other call through. Left alone, the races are lost often: the reactor completes a send within
/// microseconds, the moment the kernel has the bytes, while the pool thread is still unwinding and storing the
/// continuations of the stack's nested async methods, and any of them stored after the completion is queued to the pool.
/// That is how "h2 RunAsync begun on the thread pool (http2) ... (3 calls from elsewhere)" in OffReactorH2FixTests failed.
///
/// The same over a connection that moves, whose host follows it; begun on another reactor than the connection's; and
/// given no host, where the stack still takes the reactor a read completes on, and says it had to.
/// </summary>
internal static class OffReactorH2EarlyFlushTests
{
    private const string LearnedWarning = "[ioxide.http2] RunAsync was begun off the reactor over a pipe that isn't ioxide's, with no host";

    public static void Register(Runner runner)
    {
        // One reactor, no Rebalance: the connection's host is its reactor.
        runner.Test("h2 RunAsync begun on the thread pool over a pipe around ours, given the connection's host (http2): control: its SETTINGS flush completed on the reactor once awaited, the request is read and dispatched there",
            () => ServeOne(FlushTiming.AfterAwait));

        foreach (FlushTiming timing in new[] { FlushTiming.BeforeAwait, FlushTiming.DuringAwait, FlushTiming.PumpDoneFirst })
        {
            runner.Test($"h2 RunAsync begun on the thread pool over a pipe around ours, given the connection's host (http2): {Describe(timing)}, the request is still read and dispatched on the reactor",
                () => ServeOne(timing));
        }

        // Two reactors and Rebalance: the connection's host follows it.
        foreach (FlushTiming timing in new[] { FlushTiming.AfterAwait, FlushTiming.BeforeAwait, FlushTiming.DuringAwait, FlushTiming.PumpDoneFirst })
        {
            runner.Test($"h2 RunAsync begun on the thread pool over a pipe around ours, given the host of a connection that moves (http2): {Describe(timing)}, its requests are read and dispatched on the connection's reactor, before a move and after",
                () => ServeMoving(timing, onOtherReactor: false));
        }

        runner.Test("h2 RunAsync begun on another reactor than its connection's, over a pipe around ours, given the connection's host (http2): every read is made, and every request dispatched, on the connection's reactor",
            () => ServeMoving(FlushTiming.None, onOtherReactor: true));

        // As the stack has always done without a host, and still does: the application is told to give it one.
        runner.Test("h2 RunAsync begun on the thread pool over a pipe around ours, given no host (http2): its SETTINGS flush completed on the reactor once awaited, it takes that reactor at its first read, and a handler that leaves it still writes from there",
            () => ServeHostless(connections: 1));

        runner.Test("h2 RunAsync begun on the thread pool over a pipe around ours, given no host (http2): a stack that takes its reactor from a read says so on stderr, once a process, naming the constructor that takes the host",
            () =>
            {
                FieldInfo reported = typeof(Http2Connection).GetField("_hostLearnedReported", BindingFlags.NonPublic | BindingFlags.Static)!;
                reported.SetValue(null, 0);   // once a process: as if none had taken its reactor from a read yet
                TextWriter stderr = Console.Error;
                var captured = new StringWriter();
                Console.SetError(TextWriter.Synchronized(captured));
                try
                {
                    ServeHostless(connections: 2);
                }
                finally
                {
                    Console.SetError(stderr);
                }

                string text = captured.ToString();
                int warnings = text.Split(LearnedWarning).Length - 1;
                Assert.True(warnings == 1, $"two stacks took their reactor from a read, and the warning was written once: it was written {warnings} times");
                Assert.True(text.Contains("new Http2Connection(pipe, conn.RingHost)", StringComparison.Ordinal),
                    $"the warning names the constructor that takes the host: {text.Trim()}");
            });
    }

    private enum FlushTiming
    {
        AfterAwait,
        BeforeAwait,
        DuringAwait,
        PumpDoneFirst,
        None,   // every call passed through, every read counted from the start
    }

    private static string Describe(FlushTiming timing) => timing switch
    {
        FlushTiming.AfterAwait => "control: its SETTINGS flush completed on the reactor once awaited",
        FlushTiming.BeforeAwait => "its SETTINGS flush completed by the reactor before the stack awaited it",
        FlushTiming.DuringAwait => "its SETTINGS flush completed by the reactor while the stack was storing its await",
        _ => "its write pump ran to its end on the reactor before RunCoreAsync awaited it",
    };

    private static void ServeOne(FlushTiming timing)
    {
        var pipes = new ConcurrentQueue<ProbePipe>();
        int port = TestServer.Start(async (reactor, conn) =>
        {
            try
            {
                var pipe = new ProbePipe(new TcpConnectionDualPipe(conn), conn, timing);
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

        using var socket = new TcpClient();
        socket.Connect("127.0.0.1", port);
        socket.ReceiveTimeout = 10_000;
        Assert.Equal("ok", Exchange(socket.GetStream(), 1, preface: true));

        AssertServed(pipes.Single(p => p.Dispatches > 0), timing);
    }

    // Two reactors whose connections can move, so conn.RingHost follows the connection. A request, a move, another request.
    private static void ServeMoving(FlushTiming timing, bool onOtherReactor)
    {
        var pipes = new ConcurrentQueue<ProbePipe>();
        MoveFleet? started = null;
        using var fleet = new MoveFleet(2, async conn =>
        {
            try
            {
                var pipe = new ProbePipe(new TcpConnectionDualPipe(conn), conn, timing);
                pipes.Enqueue(pipe);
                if (onOtherReactor)
                {
                    SpinWait.SpinUntil(() => Volatile.Read(ref started) is not null, 5_000);
                    Reactor other = Volatile.Read(ref started)!.Reactors.Single(r => !ReferenceEquals(r, conn.Reactor));
                    await new ReactorSwitch(other);
                    await new RingTimer(other).DelayAsync(300);   // the preface and the request are in by now
                    Assert.True(other.OnReactorThread, "RunAsync is called on the other reactor");
                }
                else
                {
                    await Task.Delay(300).ConfigureAwait(false);
                }

                await new Http2Connection(pipe, conn.RingHost).RunAsync(_ =>
                {
                    pipe.NoteDispatch();
                    return Http2Response.Text($"{Reactor.Current?.ShardIndex}");
                });
            }
            finally
            {
                conn.DecRef();
            }
        });
        Volatile.Write(ref started, fleet);

        using var socket = new TcpClient();
        socket.Connect("127.0.0.1", fleet.Port);
        socket.ReceiveTimeout = 10_000;
        NetworkStream stream = socket.GetStream();
        string first = Exchange(stream, 1, preface: true);
        TcpConnection conn = fleet.TakeAccepted();
        Assert.True(first == $"{conn.Reactor.ShardIndex}", $"the first request was answered from reactor [{first}], the connection's is {conn.Reactor.ShardIndex}");

        Reactor to = fleet.Reactors.Single(r => !ReferenceEquals(r, conn.Reactor));
        Moves.To(conn, to);
        string second = Exchange(stream, 3, preface: false);
        Assert.True(second == $"{to.ShardIndex}", $"once the connection had moved, the request was answered from reactor [{second}], the connection's is {to.ShardIndex}");

        AssertServed(pipes.Single(p => p.Dispatches > 0), timing);
    }

    // No host: the control's timing, so the first read is made on the reactor, and a streamed handler that leaves it.
    private static void ServeHostless(int connections)
    {
        var pipes = new ConcurrentQueue<ProbePipe>();
        int port = TestServer.Start(async (reactor, conn) =>
        {
            try
            {
                var pipe = new ProbePipe(new TcpConnectionDualPipe(conn), conn, FlushTiming.AfterAwait);
                pipes.Enqueue(pipe);
                await Task.Delay(300).ConfigureAwait(false);

                await new Http2Connection(pipe).RunAsync(async (_, writer) =>
                {
                    pipe.NoteDispatch();
                    await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);   // on the thread pool
                    writer.WriteHeaders(new Http2Response { Status = 200 });
                    writer.Write("ok"u8);
                    await writer.FlushAsync();
                });
            }
            finally
            {
                conn.DecRef();
            }
        });

        for (int i = 0; i < connections; i++)
        {
            using var socket = new TcpClient();
            socket.Connect("127.0.0.1", port);
            socket.ReceiveTimeout = 10_000;
            Assert.Equal("ok", Exchange(socket.GetStream(), 1, preface: true));
        }

        ProbePipe[] served = pipes.Where(p => p.Dispatches > 0).ToArray();
        Assert.Equal(connections, served.Length);
        foreach (ProbePipe pipe in served)
        {
            AssertServed(pipe, FlushTiming.AfterAwait);
        }
    }

    private static void AssertServed(ProbePipe served, FlushTiming timing)
    {
        Assert.True(timing == FlushTiming.None || served.TimingHeld, $"the SETTINGS flush completed as the probe was to make it: {Describe(timing)}");
        Assert.True(served.DispatchedOnReactor,
            $"the request was dispatched on the reactor: {served.DispatchedOff} of {served.Dispatches} were dispatched off it, {served.ReadsOff} of the {served.ReadsOff + served.ReadsOn} reads after the SETTINGS flush made off it");
        Assert.True(served.ReadsOff == 0, $"every read after the SETTINGS flush was made on the reactor: {served.ReadsOff} of {served.ReadsOff + served.ReadsOn} were made off it");

        // Begun on another reactor, its SETTINGS are written from there, and with every call counted those are too.
        Assert.True(timing == FlushTiming.None || served.WritesOff == 0, $"every write after the SETTINGS flush was made on the reactor: {served.WritesOff} were made off it");
    }

    /// <summary>
    /// An h2c client with prior knowledge: the first request is sent with the preface and an empty SETTINGS in one write,
    /// so it is in before the server reads anything. Reads until the stream ends.
    /// </summary>
    private static string Exchange(NetworkStream stream, int streamId, bool preface)
    {
        byte[] headers = [.. Header(GetBlock.Length, 0x1, 0x5, streamId), .. GetBlock];
        stream.Write(preface ? [.. "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray(), 0, 0, 0, 0x4, 0, 0, 0, 0, 0, .. headers] : headers);

        var body = new List<byte>();
        byte[] header = new byte[9];
        while (true)
        {
            stream.ReadExactly(header);
            int length = (header[0] << 16) | (header[1] << 8) | header[2];
            int id = (int)(BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(5)) & 0x7FFFFFFF);
            byte[] payload = new byte[length];
            stream.ReadExactly(payload);

            if (header[3] == 0x7)
            {
                throw new Exception("the server sent GOAWAY before answering");
            }
            if (header[3] == 0x3 && id == streamId)
            {
                throw new Exception($"the server reset stream {streamId}");
            }
            if (id == streamId && header[3] == 0x0)
            {
                body.AddRange(payload);
            }
            if (id == streamId && header[3] is 0x0 or 0x1 && (header[4] & 0x1) != 0)
            {
                return Encoding.ASCII.GetString(body.ToArray());
            }
        }
    }

    // :method GET, :scheme http, :path / and an :authority, a literal not indexed: the same block on every stream.
    private static readonly byte[] GetBlock = [0x82, 0x86, 0x84, 0x01, 9, .. "a.example"u8.ToArray()];

    private static byte[] Header(int length, byte type, byte flags, int streamId) =>
    [
        (byte)(length >> 16), (byte)(length >> 8), (byte)length, type, flags,
        (byte)(streamId >> 24), (byte)(streamId >> 16), (byte)(streamId >> 8), (byte)streamId,
    ];

    /// <summary>
    /// One connection's transport, every call passed through to ioxide's own pipe but the first flush, which completes
    /// with the timing asked for. Notes where each read and write after that flush is made, and where the requests were
    /// dispatched: on the reactor means on the connection's, wherever it is by then.
    /// </summary>
    private sealed class ProbePipe : IDuplexPipe, IValueTaskSource<FlushResult>
    {
        private readonly TcpConnection _conn;
        private readonly FlushTiming _timing;
        private int _firstFlush;
        private int _settingsOut;
        private int _readsOn;
        private int _readsOff;
        private int _writesOff;
        private int _dispatches;
        private int _dispatchedOff;
        private int _timingHeld;

        // The first flush, as the stack sees it.
        private ValueTask<FlushResult> _inner;
        private FlushResult _result;
        private int _status;   // 0 pending, 1 done

        public ProbePipe(IDuplexPipe inner, TcpConnection conn, FlushTiming timing)
        {
            _conn = conn;
            _timing = timing;
            _settingsOut = timing == FlushTiming.None ? 1 : 0;
            Input = new Reader(inner.Input, this);
            Output = new Writer(inner.Output, this);
        }

        private bool OnReactor => _conn.Reactor.OnReactorThread;

        public PipeReader Input { get; }
        public PipeWriter Output { get; }

        public int Dispatches => Volatile.Read(ref _dispatches);
        public int DispatchedOff => Volatile.Read(ref _dispatchedOff);
        public bool DispatchedOnReactor => Volatile.Read(ref _dispatchedOff) == 0;
        public int ReadsOn => Volatile.Read(ref _readsOn);
        public int ReadsOff => Volatile.Read(ref _readsOff);
        public int WritesOff => Volatile.Read(ref _writesOff);
        public bool TimingHeld => Volatile.Read(ref _timingHeld) == 1;

        public void NoteDispatch()
        {
            Interlocked.Increment(ref _dispatches);
            if (!OnReactor)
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
            if (OnReactor)
            {
                Interlocked.Increment(ref _readsOn);
            }
            else
            {
                Interlocked.Increment(ref _readsOff);
            }
        }

        private void NoteWrite()
        {
            if (Volatile.Read(ref _settingsOut) == 1 && !OnReactor)
            {
                Interlocked.Increment(ref _writesOff);
            }
        }

        private ValueTask<FlushResult> Flush(ValueTask<FlushResult> pending)
        {
            // The stack's first flush, made off the reactor, is its SETTINGS; each connection, the harness's listen probe too, has its own probe.
            if (_timing == FlushTiming.None || Interlocked.Exchange(ref _firstFlush, 1) != 0 || OnReactor)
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

            if (_timing == FlushTiming.PumpDoneFirst)
            {
                // The flush completes on the reactor and the rest of the write pump runs there to its end, while this thread
                // is still inside the pump's await: once it is back, RunCoreAsync's await of the pump finds it done and goes on
                // at once, on the pool.
                bool done = SpinWait.SpinUntil(() => _inner.IsCompleted, 10_000);
                _result = _inner.Result;
                Volatile.Write(ref _status, 1);
                Volatile.Write(ref _settingsOut, 1);
                using var ran = new ManualResetEventSlim();
                _conn.RingHost.ScheduleOnReactor(_ =>
                {
                    try
                    {
                        continuation(state);
                    }
                    finally
                    {
                        ran.Set();
                    }
                }, null);
                bool pumped = ran.Wait(10_000);
                Volatile.Write(ref _timingHeld, done && pumped ? 1 : 0);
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
            await new ReactorSwitch(_conn.RingHost);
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
            public override Span<byte> GetSpan(int sizeHint = 0)
            {
                owner.NoteWrite();
                return inner.GetSpan(sizeHint);
            }

            public override Memory<byte> GetMemory(int sizeHint = 0)
            {
                owner.NoteWrite();
                return inner.GetMemory(sizeHint);
            }

            public override void Advance(int bytes)
            {
                owner.NoteWrite();
                inner.Advance(bytes);
            }

            public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
            {
                owner.NoteWrite();
                return owner.Flush(inner.FlushAsync(cancellationToken));
            }

            public override void CancelPendingFlush() => inner.CancelPendingFlush();
            public override void Complete(Exception? exception = null) => inner.Complete(exception);
        }
    }
}
