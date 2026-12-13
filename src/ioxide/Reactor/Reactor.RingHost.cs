using System.Collections.Concurrent;
using ioxide.tls;
using System.Runtime.InteropServices;
using System.Runtime.CompilerServices;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// The reactor as an <see cref="IRingHost"/>. Each client submission allocates a slot holding its
/// completion; the CQE carries the slot in user_data, so routing is O(1) and per-operation -
/// concurrent ops on the same fd never collide and nothing is registered around fd lifetimes.
/// The engine knows nothing about client types.
/// </summary>
public sealed unsafe partial class Reactor : IRingHost
{
    // In-flight client ops: slot → completion. Reactor-thread-only; starts at ServerConfig.OpSlots, grows on demand.
    private IRingCompletion?[] _opTargets;

    // One timespec per op slot, for IORING_OP_TIMEOUT. The kernel reads it when it consumes the
    // SQE, so it has to outlive the submission; hanging it off the slot makes its lifetime
    // exactly the operation's, with no allocation per wait.
    private __kernel_timespec* _opTimespecs;
    private int _opTimespecCapacity;
    private int[] _opFree;
    private int   _opFreeTop;

    // Off-reactor submissions marshal here (single-issuer SQ).
    private readonly record struct RemoteOp(byte Opcode, int Fd, nint Buffer, int Length, long Offset, IRingCompletion Completion);
    private readonly ConcurrentQueue<RemoteOp> _remoteOps = new();

    // Typed per-reactor services (clients opened in OnStart; handlers fetch them).
    private readonly Dictionary<Type, object> _services = new();

    public void AddService<T>(T service) where T : class
    {
        _services[typeof(T)] = service;
    }

    /// <summary>
    /// Get a service registered with <see cref="AddService{T}"/>; throws if absent.
    /// </summary>
    public T GetService<T>() where T : class
    {
        return _services.TryGetValue(typeof(T), out object? service)
            ? (T)service
            : throw new InvalidOperationException(
                $"No {typeof(T).Name} registered on reactor {_id}. Register it from OnStart with AddService.");
    }

    // Every TLS service started on this reactor, registered or not: Teardown frees them last.
    private List<TlsService>? _tlsServices;

    internal void OwnTlsService(TlsService service) => (_tlsServices ??= []).Add(service);

    // One per client started on this reactor, several of one type included: the stop runs them first, once.
    private List<Action>? _stoppers;

    /// <summary>
    /// Register a callback the reactor runs once on its thread when it stops, before it closes its
    /// listeners and connections. Call from <c>OnStart</c>. A client started on the reactor disposes
    /// itself there: it closes its idle connections, fails the requests waiting on it and frees what
    /// it holds, while the reactor can still run what that wakes.
    /// </summary>
    public void AddStopper(Action stopper) => (_stoppers ??= []).Add(stopper);

    /// <summary>
    /// Runs on the reactor thread before the loop starts - open ring-native clients here.
    /// </summary>
    public Action<Reactor>? OnStart;

    /// <summary>
    /// The per-connection TCP handler, invoked once per accepted connection (CQE accept path), on the reactor that
    /// accepted it, or on the less busy one that reactor handed it to (<see cref="TcpOptions.BalanceAccepts"/>).
    /// </summary>
    /// <remarks>
    /// It is given the connection alone. Under <see cref="TcpOptions.Rebalance"/> the connection can change reactors at
    /// a read, so the reactor a handler started on is not kept: what belongs to a reactor is taken where it is used,
    /// from the connection (<see cref="TcpConnection.Reactor"/>, <see cref="TcpConnection.RingHost"/>) or from the
    /// thread's reactor (<see cref="Current"/>, <c>PgPool.Current</c>, and <c>RingPool&lt;T&gt;.RentAsync()</c>, which rents
    /// from its pool).
    ///
    /// The returned task is the handler's hold on the connection. When it ends, returned or thrown, the reactor lets go
    /// of the connection for it: a FIN to a peer still connected, and the connection recycled once the peer closes. So
    /// it must not end while anything still uses the connection or its pipes: await that first. What the
    /// handler posted to the connection's reactor before it ended runs before the release. A thrown exception is logged.
    /// A handler that called the now obsolete <see cref="TcpConnection.DecRef"/> early holds its connection, and its FIN,
    /// until it returns.
    /// </remarks>
    public Func<TcpConnection, Task> TcpHandle = null!;

    /// <summary>
    /// Raised on the reactor's own thread when it is ending because of a fault rather than a
    /// <see cref="Stop"/> - a kernel that refuses to create the ring included. It runs before the
    /// teardown, which drains nothing: once it returns, the clients started on the reactor stop, its
    /// listeners close and its connections are aborted, and the ring and what nothing holds are freed.
    /// From then on it is a stopped reactor, whatever the fault, a refused ring included. When the
    /// ring is what was refused, a ring op is refused while this runs already: there is no ring to take it.
    /// A connection still open stays allocated until the process exits, its descriptor and the
    /// receive memory it can reach included, since no completion will let it go. Handle it to log,
    /// to start a new <see cref="Reactor"/> in this one's place (a reactor runs once), or to bring the
    /// process down deliberately.
    /// </summary>
    /// <remarks>
    /// Without a handler the exception propagates out of <see cref="Run"/>, which on a bare
    /// <c>new Thread(reactor.Run)</c> terminates the process; caught around <see cref="Run"/>, it
    /// leaves a stopped reactor too. Which of the two is right is the host's call: losing one shard
    /// of N silently is as bad as taking the server down unasked.
    ///
    /// A throw from the host's code the reactor calls doesn't come here: a posted callback's, a ticker's, a stopper's, a
    /// connection or datagram handler's and a ring op's completion's (<see cref="IRingCompletion.Complete"/>, and what it
    /// resumes inline) are each caught and written to stderr, and the reactor goes on. One exception: a continuation hung
    /// by hand on a connection's <see cref="TcpConnection.ReadAsync"/> or <see cref="TcpConnection.FlushAsync"/> runs
    /// inside the dispatch of the receive or the send, and one that throws ends the reactor here.
    /// </remarks>
    public Action<Reactor, Exception>? OnFault;

    /// <summary>
    /// The per-connection QUIC handler, invoked once per adopted connection (CID demux path).
    /// Null: no handler is launched (raw engine mode, e.g. a custom <see cref="QuicConnection"/>
    /// subclass consuming its own events). It is given the connection alone, which stays on its reactor for its
    /// life (<see cref="QuicConnection.Reactor"/>).
    /// </summary>
    /// <remarks>
    /// The returned task is the handler's hold on the connection: when it ends, returned or thrown, the reactor lets go
    /// of it for the handler, so it must not end while anything still uses the connection: return the task that serves
    /// it (an HTTP/3 connection's <c>RunAsync</c>), not one that ends before it. Until it ends, a request owed an
    /// answer keeps the keep-alive pinging. <see cref="QuicConnection.DecRef"/> does nothing here. A thrown exception
    /// is logged.
    /// </remarks>
    public Func<QuicConnection, Task>? QuicHandle;

    public void SubmitConnect(int fd, nint sockaddr, int sockaddrLen, IRingCompletion completion)
    {
        // CONNECT: sockaddr in addr, its length in off, len stays 0.
        SubmitClientOp(IORING_OP_CONNECT, fd, sockaddr, length: 0, offset: sockaddrLen, completion);
    }

    public void SubmitSend(int fd, nint buffer, int length, IRingCompletion completion)
    {
        SubmitClientOp(IORING_OP_SEND, fd, buffer, length, offset: 0, completion);
    }

    // A SENDMSG of a msghdr that stays valid until it completes: the close_notify a connection under kTLS transmit sends
    // ahead of its FIN (TcpConnection.EndWriteSide), whose record type rides in a cmsg. Reactor thread only. Submitted at
    // once, so the kernel takes the socket while the fd is still the connection's: an SQE left in the queue past this pass
    // could meet the fd closed by the connection's recycle and taken by the next accept, and send there.
    internal void SubmitSendMsg(int fd, nint msghdr, IRingCompletion completion)
    {
        ObjectDisposedException.ThrowIf(_stopRequested, this);
        SubmitClientOpCore(IORING_OP_SENDMSG, fd, msghdr, length: 1, offset: 0, completion);
        while (_ring.SubmitAndWait(0) > 0)
        {
        }
    }

    // A SEND submitted at once, for the same reason as SubmitSendMsg: BoringSSL's close_notify, behind what the writer
    // still held, whose buffer stays valid until it completes. Reactor thread only.
    internal void SubmitSendNow(int fd, nint buffer, int length, IRingCompletion completion)
    {
        ObjectDisposedException.ThrowIf(_stopRequested, this);
        SubmitClientOpCore(IORING_OP_SEND, fd, buffer, length, offset: 0, completion);
        while (_ring.SubmitAndWait(0) > 0)
        {
        }
    }

    public void SubmitRecv(int fd, nint buffer, int length, IRingCompletion completion)
    {
        SubmitClientOp(IORING_OP_RECV, fd, buffer, length, offset: 0, completion);
    }

    public void SubmitRead(int fd, nint buffer, int length, long offset, IRingCompletion completion)
    {
        SubmitClientOp(IORING_OP_READ, fd, buffer, length, offset, completion);
    }

    public void SubmitWrite(int fd, nint buffer, int length, long offset, IRingCompletion completion)
    {
        SubmitClientOp(IORING_OP_WRITE, fd, buffer, length, offset, completion);
    }

    /// <summary>
    /// Completes after <paramref name="nanoseconds"/>, on this reactor. Shares the slot table and
    /// completion routing with the fd ops, but not their submission: a timeout carries a deadline
    /// where they carry a buffer, so it fills its own SQE rather than putting a branch in theirs.
    /// </summary>
    public void SubmitTimeout(long nanoseconds, IRingCompletion completion)
    {
        if (Environment.CurrentManagedThreadId != _reactorThreadId && _reactorThreadId != 0)
        {
            // The duration rides in the offset field of the queued record, which a timeout
            // otherwise leaves unused.
            HandOff(IORING_OP_TIMEOUT, fd: -1, buffer: 0, length: 0, nanoseconds, completion);
            return;
        }

        ObjectDisposedException.ThrowIf(_stopRequested, this);
        SubmitTimeoutCore(nanoseconds, completion);
    }

    private void SubmitTimeoutCore(long nanoseconds, IRingCompletion completion)
    {
        int slot = AllocOpSlot(completion);
        EnsureTimespecCapacity();

        // The deadline cannot be resolved before the slot is: the address the SQE carries is
        // this slot's.
        __kernel_timespec* ts = _opTimespecs + slot;
        long ns = nanoseconds < 1 ? 1 : nanoseconds;
        ts->tv_sec  = ns / 1_000_000_000L;
        ts->tv_nsec = ns % 1_000_000_000L;

        // No fd and no buffer: addr points at the deadline and len=1 says it is one timespec.
        // off stays 0, so this is purely time-based rather than also waiting on a number of
        // completions.
        Emit(IORING_OP_TIMEOUT, fd: -1, addr: (ulong)ts, len: 1, off: 0, slot);
    }

    private void SubmitClientOp(byte opcode, int fd, nint buffer, int length, long offset, IRingCompletion completion)
    {
        // Off-reactor callers hand over and wake, like every other producer.
        if (Environment.CurrentManagedThreadId != _reactorThreadId && _reactorThreadId != 0)
        {
            HandOff(opcode, fd, buffer, length, offset, completion);
            return;
        }

        ObjectDisposedException.ThrowIf(_stopRequested, this);
        SubmitClientOpCore(opcode, fd, buffer, length, offset, completion);
    }

    /// <summary>
    /// The SQ has one issuer, so a caller on any other thread queues the op and wakes the reactor
    /// to submit it on its own. Kept out of the submitters - the thread test stays there, this is
    /// the cold half and is marked so it does not get inlined back into a path that never runs it.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void HandOff(byte opcode, int fd, nint buffer, int length, long offset, IRingCompletion completion)
    {
        // From the stop on nothing is submitted. Throwing, as a ReactorSwitch does, also ends a loop that ignores an error result.
        ObjectDisposedException.ThrowIf(_stopRequested, this);

        _remoteOps.Enqueue(new RemoteOp(opcode, fd, buffer, length, offset, completion));
        Wake();

        if (_postsClosed)
        {
            DrainStoppedOps();   // stopped while it was queued
        }
    }

    // Ops a stopped reactor never took complete as cancelled, on the thread pool: inline at the end of Teardown, a
    // continuation that submits again would reach a ring that is gone.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void DrainStoppedOps()
    {
        // As in DrainStoppedPosts: an op that saw the queue open must not be stranded.
        Interlocked.MemoryBarrier();

        while (_remoteOps.TryDequeue(out RemoteOp op))
        {
            ThreadPool.UnsafeQueueUserWorkItem(static cancelled => cancelled.Reactor.CompleteClientOp(cancelled.Completion, -ECANCELED),
                (Reactor: this, op.Completion), preferLocal: false);
        }
    }

    // A completion is its client's code, and so is the continuation it resumes inline. One that throws is reported, as a
    // post that throws is, and whatever called it goes on: the dispatch, with the rest of its batch, where the throw would
    // end the reactor and every connection on it; a stop, which it would make a fault; the thread pool, where it would end
    // the process. Out of line on purpose, reached from the dispatchers by a tail jump: inlined there, the chain it inlines
    // (a RingOpSource down to the awaiting state machine) made them save more registers on every completion, a receive's
    // included. The JIT of .NET 10 and 11 inlines no method with a catch anyway; this keeps it so if a later one does.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void CompleteClientOp(IRingCompletion completion, int result)
    {
        try
        {
            completion.Complete(result);
        }
        catch (Exception e)
        {
            ReportCompletionThrew(e);
        }
    }

    // A call of its own: the message's builder, a local of CompleteClientOp's, would be zeroed on every completion.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ReportCompletionThrew(Exception e)
    {
        Console.Error.WriteLine($"[r{_id}] IOX-CORE-002 ring op completion threw: {e}");
    }

    // The stop's: each op still in the table ends through its own completion, as a cancelled one does while running.
    private void CancelClientOps()
    {
        for (int slot = 0; slot < _opTargets.Length; slot++)
        {
            if (_opTargets[slot] != null)
            {
                SubmitCancel(Tag(KindClient, 0, slot));
            }
        }
    }

    private void SubmitClientOpCore(byte opcode, int fd, nint buffer, int length, long offset, IRingCompletion completion)
    {
        int slot = AllocOpSlot(completion);
        Emit(opcode, fd, (ulong)buffer, (uint)length, (ulong)offset, slot);
    }

    /// <summary>
    /// Writes one SQE and tags it for the client dispatch. Every client op ends here, whatever its
    /// fields mean: a buffer and a length for the fd ops, a deadline and a count of one for a
    /// timeout.
    /// </summary>
    private void Emit(byte opcode, int fd, ulong addr, uint len, ulong off, int slot)
    {
        IoUringSqe* sqe = GetSqeOrFlush();
        Unsafe.InitBlockUnaligned(sqe, 0, 64);

        sqe->opcode    = opcode;
        sqe->fd        = fd;
        sqe->addr      = addr;
        sqe->len       = len;
        sqe->off       = off;
        sqe->user_data = Tag(KindClient, 0, slot);
    }

    private void DrainRemoteOps()
    {
        while (_remoteOps.TryDequeue(out RemoteOp op))
        {
            // Handed over before the stop and taken after it: submitted now, it could miss the stop's one cancel.
            if (_stopRequested)
            {
                CompleteClientOp(op.Completion, -ECANCELED);
            }
            // The only place the two submissions have to be told apart, and off the hot path:
            // once per cross-thread handover, not once per op.
            else if (op.Opcode == IORING_OP_TIMEOUT)
            {
                SubmitTimeoutCore(op.Offset, op.Completion);
            }
            else
            {
                SubmitClientOpCore(op.Opcode, op.Fd, op.Buffer, op.Length, op.Offset, op.Completion);
            }
        }
    }

    // Grown to match _opTargets, so a slot always has a timespec behind it.
    private void EnsureTimespecCapacity()
    {
        if (_opTimespecCapacity >= _opTargets.Length)
        {
            return;
        }

        // Queued timeouts point into this block until submitted; a failed prep ends a submit early.
        while (_opTimespecs != null && _ring.SubmitAndWait(0) > 0)
        {
        }

        nuint bytes = (nuint)(_opTargets.Length * sizeof(__kernel_timespec));
        _opTimespecs = _opTimespecs == null
            ? (__kernel_timespec*)NativeMemory.Alloc(bytes)
            : (__kernel_timespec*)NativeMemory.Realloc(_opTimespecs, bytes);
        _opTimespecCapacity = _opTargets.Length;
    }

    private int AllocOpSlot(IRingCompletion completion)
    {
        if (_opFreeTop == 0)
        {
            int oldLength = _opTargets.Length;
            Array.Resize(ref _opTargets, oldLength * 2);
            Array.Resize(ref _opFree, oldLength * 2);
            for (int i = oldLength * 2 - 1; i >= oldLength; i--)
            {
                _opFree[_opFreeTop++] = i;
            }
        }

        int slot = _opFree[--_opFreeTop];
        _opTargets[slot] = completion;
        return slot;
    }
}
