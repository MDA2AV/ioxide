using System.Threading.Tasks.Sources;

// ReSharper disable SuggestVarOrType_BuiltInTypes

namespace ioxide;

/// <summary>
/// The connection's flush lifecycle: hand the buffered response to the reactor for sending and park the
/// caller until that send completes - an adapter through its <see cref="IFlushListener"/>, FlushAsync's
/// awaiter through this connection's own, an <see cref="IValueTaskSource"/>. The reactor chooses a plain
/// SEND for a contiguous response or a vectored SENDMSG for a segmented one (TcpConnection.Write.Segmented.cs).
/// </summary>
public sealed unsafe partial class TcpConnection : IValueTaskSource, IFlushListener
{
    private ManualResetValueTaskSourceCore<bool> _flushSignal = new()
    {
        RunContinuationsAsynchronously = false,
    };
    // 0 idle, 1 armed (whole, and queued for the reactor), 2 with the kernel - which may read the slab until
    // the send's final completion, so only that completion may end a flush in state 2 (#221, #244).
    private int _flushArmed;
    private int _flushInProgress;

    // Who the armed flush signals: the adapter parked on it, or this connection for FlushAsync's awaiter.
    // Written past the in-progress guard and before the arm, taken by whoever disarms before it lets go
    // of the guard.
    private IFlushListener? _flushListener;

    internal bool FlushSubmitted => Volatile.Read(ref _flushArmed) == 2;

    /// <summary>
    /// Whether a flush has been handed over, so that <see cref="FlushArmedMs"/> is its own and the send
    /// clock applies. <see cref="FlushOutstanding"/> comes sooner, while the stamp is still the last
    /// flush's, or 0.
    /// </summary>
    internal bool FlushArmed => Volatile.Read(ref _flushArmed) != 0;

    /// <summary>
    /// The reactor's cached clock at the moment a flush was handed over. The sweep reads it against
    /// <see cref="TcpOptions.SendTimeoutMs"/> while the flush is armed, and afterwards as the last time
    /// the server sent, which restarts the read clock.
    ///
    /// Written before every arm and never cleared, because clearing it would put a store on
    /// CompleteFlush, which is the hottest path in the server.
    /// </summary>
    internal long FlushArmedMs;

    /// <summary>
    /// Whether a flush is outstanding - which is what tells the reactor's sweep that this
    /// connection is sending rather than waiting on its peer, so the read clock does not govern it,
    /// and the send one does once it has armed (<see cref="FlushArmed"/>). Read rather than
    /// <see cref="FlushArmedMs"/> being non-zero, so the stamp never has to double as a flag.
    /// </summary>
    internal bool FlushOutstanding => Volatile.Read(ref _flushInProgress) != 0;

    /// <summary>
    /// Sends what was written since the last flush, and completes when the send has, or when the connection closes under
    /// it; at once when nothing was written or the connection is closed. One at a time: a flush while one is in flight
    /// throws <see cref="InvalidOperationException"/>.
    /// </summary>
    /// <remarks>
    /// Await it. What waits on it is resumed inline by the send's completion, inside the reactor's dispatch: an async
    /// method's throw stays in its task, but a continuation hung on it by hand that throws ends the reactor and every
    /// connection on it (<see cref="Reactor.OnFault"/>), where a ring op's completion that throws is caught
    /// (<see cref="IRingCompletion.Complete"/>).
    /// </remarks>
    public ValueTask FlushAsync()
    {
        if (Volatile.Read(ref _closed) == 1)
        {
            if (!FlushSubmitted)
            {
                DropStaged();
            }

            return default;
        }

        // One flush at a time: the parked caller waits on _flushSignal, a single
        // ManualResetValueTaskSourceCore with room for exactly one continuation. A second flush
        // would hand a second awaiter the same token and the source would throw on the second
        // OnCompleted instead - deeper, and on the reactor thread. An application that flushes
        // twice concurrently has a bug in its own write serialization, and hearing about it here
        // is the point.
        if (Interlocked.Exchange(ref _flushInProgress, 1) == 1)
        {
            throw new InvalidOperationException("FlushAsync already in progress.");
        }

        return FlushCore();
    }

    /// <summary>
    /// The teardown counterpart of <see cref="FlushAsync"/>: flush what is staged, but say nothing
    /// and send nothing when a flush is already in flight.
    /// </summary>
    /// <remarks>
    /// For the internal callers that flush on the application's behalf while tearing a connection
    /// down, <see cref="ioxide.tls.TlsConnectionDualPipe.DisposeAsync"/> above all. They flush
    /// unconditionally because a handler that wrote its response and never flushed has nothing else
    /// to carry it out, and against a flush the application left in flight that unconditional call
    /// threw out of a finally and faulted the connection handler (#234).
    ///
    /// Skipping loses nothing: while _flushInProgress is set every GetSpan/GetMemory/Advance/Write
    /// is refused (TcpConnection.Write.cs), and so is ReadFileAsync (TcpConnection.FileRead.cs), so
    /// nothing can have entered the slab since the in-flight flush armed, and that flush snapshotted
    /// everything that was already there. A second flush would compute target == 0 and return anyway.
    ///
    /// Not the same as relaxing the guard above. A caller that means "send my bytes" must still
    /// hear that they were not sent.
    /// </remarks>
    internal ValueTask FlushIfIdleAsync()
    {
        if (Volatile.Read(ref _closed) == 1)
        {
            if (!FlushSubmitted)
            {
                DropStaged();
            }

            return default;
        }

        if (Interlocked.Exchange(ref _flushInProgress, 1) == 1)
        {
            return default;
        }

        return FlushCore();
    }

    /// <summary>
    /// <see cref="FlushAsync"/> for an adapter that parks itself instead of an awaiter: true when the
    /// flush is already over (nothing staged, or the connection closed), false when it was handed to
    /// the reactor - and then whichever path disarms it calls <paramref name="listener"/>, once, on
    /// its own thread.
    /// </summary>
    internal bool TryFlushOrPark(IFlushListener listener)
    {
        if (Volatile.Read(ref _closed) == 1)
        {
            if (!FlushSubmitted)
            {
                DropStaged();
            }

            return true;
        }

        if (Interlocked.Exchange(ref _flushInProgress, 1) == 1)
        {
            throw new InvalidOperationException("FlushAsync already in progress.");
        }

        return !ArmFlush(listener, out _);
    }

    // The connection is already torn down, so the staged bytes are dropped rather than kept:
    // nothing will ever send them, and leaving the tail where it was made every later write append
    // to a slab that only ever grew - a writer that keeps producing against a peer that has gone
    // reaches gigabytes, because doubling the slab is the one thing that never fails.
    //
    // Segmented needs its own release, and zeroing the tail alone did nothing for it: once
    // _inOverflow is set every write is routed to overflow rather than to the slab, so the
    // growth continued one segment per fill. Clear() has always released them on recycle;
    // this is the same release on the path that never reaches recycle.
    private void DropStaged()
    {
        WriteTail = 0;
        if (_ovCount > 0)
        {
            ReleaseOverflow();
        }
    }

    // FlushAsync and FlushIfIdleAsync past their guards: the connection parks itself on the flush.
    private ValueTask FlushCore()
        => ArmFlush(this, out int gen) ? new ValueTask(this, (short)gen) : default;

    // Every entry point past its guard: whoever gets here owns _flushInProgress and is the one flush
    // the connection is allowed to have outstanding. False when nothing was staged - the flush is
    // over before it started, and the listener slot was never touched. <paramref name="listener"/>
    // is the adapter parking on the flush, or this connection for FlushAsync's awaiter;
    // <paramref name="gen"/> is the life the flush belongs to, which its awaiter's token carries.
    private bool ArmFlush(IFlushListener listener, out int gen)
    {
        int target = WriteTail;
        for (int i = 0; i < _ovCount; i++)
        {
            target += _ov![i].Used;
        }
        if (target == 0)
        {
            Volatile.Write(ref _flushInProgress, 0);
            gen = 0;

            return false;
        }

        // Before arming: once armed, a close on the reactor can complete the flush, and a Reset after it
        // would lose that. So the listener readies its value task here, past the guard and with
        // something to send, and the slot the disarming path reads is set next; the arm publishes both,
        // with what is to be sent.
        listener.OnParking();
        _flushListener = listener;
        Volatile.Write(ref FlushArmedMs, _reactor.NowMs);   // the send clock; before the arm, so the sweep sees both

        // Refused where main refused it, before what the kernel may still be sending of the last one is touched: its length
        // and its iovec, which the writes below are for. The guard keeps this from happening; the arm below checks again.
        if (Volatile.Read(ref _flushArmed) != 0)
        {
            throw new InvalidOperationException("FlushAsync already armed.");
        }

        WriteInFlight = target;

        // A segmented response that spilled past the primary slab is gathered into SENDMSG: one, or one per
        // UIO_MAXIOV iovecs past that (BuildIovec).
        _flushVectored = _inOverflow;
        if (_flushVectored)
        {
            BuildIovecOrLetGo();
        }

        gen = Volatile.Read(ref _generation);
        s_armFlushHook?.Invoke(this, 0);

        // Armed last, once the flush is whole: whoever finds it armed may take it - the reactor its entry reaches, one its
        // connection has just come to (Reactor.Adopt), or one that an entry read half-way through an arrival reaches,
        // which can name another connection of the reactor left, in the same slot under the same tag number - or end it,
        // as a close does. Where to queue it is read only after the arm, never hoisted above it: a reactor the connection
        // arrives on then either is where the entry goes, or finds the flush armed (MovePickupTests' litmus, and "move
        // flush: whoever takes an armed flush finds it whole").
        if (Interlocked.CompareExchange(ref _flushArmed, 1, 0) != 0)
        {
            throw new InvalidOperationException("FlushAsync already armed.");
        }

        // The tag's generation lets the reactor drop a flush whose connection closed (or
        // whose slot was reused) before the queue drained.
        _reactor.EnqueueFlush(Slot, TagGen);
        s_armFlushHook?.Invoke(this, 1);

        // Race recovery: if close raced in after the entry guard, self-complete so we
        // don't hang on a send the reactor will never make.
        if (Volatile.Read(ref _closed) == 1)
        {
            ReleaseParkedFlush();
        }

        return true;
    }

    // Its one allocation can throw, and with nothing armed yet no clock or close would end a flush left half-way: the guard
    // goes, as for a flush that never began, and the caller hears of it.
    private void BuildIovecOrLetGo()
    {
        try
        {
            BuildIovec();
        }
        catch
        {
            _flushListener = null;
            Volatile.Write(ref _flushInProgress, 0);
            throw;
        }
    }

    // The reactor takes a queued flush to the kernel. Fails if it was released first.
    internal bool TryClaimFlush() => Interlocked.CompareExchange(ref _flushArmed, 2, 1) == 1;

    // Frees a caller parked on a flush the kernel does not have. One it has completes with the send.
    private void ReleaseParkedFlush()
    {
        if (Interlocked.CompareExchange(ref _flushArmed, 0, 1) == 1)
        {
            DeliverFlush();
        }
    }

    // The one signal of a flush whose arm the caller took back. The listener is taken before the
    // in-progress guard is released, so a flush that starts the moment it is - the listener's own,
    // inline, or another thread's - cannot be signalled in this one's place; and the guard is free
    // before the call, so that inline flush is not refused. None left when an abort let the caller go
    // (ReleaseAbortedFlush).
    private void DeliverFlush()
    {
        IFlushListener? listener = _flushListener;   // set before every arm
        _flushListener = null;
        Volatile.Write(ref _flushInProgress, 0);
        listener?.OnFlushDone();
    }

    // A flush from another thread that reached the reactor after its connection's abort (DrainFlushQ): let go unsent, its
    // bytes dropped, as MarkClosed lets go one the kernel doesn't have. Not if the caller's own closed check took it back
    // first. Reactor thread.
    internal void DropFlushAfterAbort()
    {
        if (Interlocked.CompareExchange(ref _flushArmed, 0, 1) == 1)
        {
            DropStaged();
            WriteInFlight = 0;
            DeliverFlush();
        }
    }

    // Tests only: called with 0 just before a flush is armed, and with 1 once it is armed and queued, before its closed
    // re-check, to line a flush from another thread up against an abort. Null otherwise.
    private static Action<TcpConnection, int>? s_armFlushHook;

    // An abort: a caller waiting on a flush the kernel has is let go now, the connection closed. The send goes on, and the
    // in-progress guard with it until it is over, so the FIN waits for it, and what is written meanwhile is dropped
    // (WritesDropped) rather than put in the slab the kernel still sends from. Reactor thread.
    internal void ReleaseAbortedFlush()
    {
        if (Volatile.Read(ref _flushArmed) == 2)
        {
            _flushListener?.OnFlushDone();
            _flushListener = null;
        }
    }

    // Closed, with a send still out that an abort let its caller go from: what is written goes nowhere.
    private bool WritesDropped => Volatile.Read(ref _closed) == 1;

    // FlushAsync parks the connection itself, and its awaiter's value task is _flushSignal.
    void IFlushListener.OnParking() => _flushSignal.Reset();

    void IFlushListener.OnFlushDone() => _flushSignal.SetResult(true);

    // Called by the reactor's send-completion path.
    internal void CompleteFlush()
    {
        if (_ovCount > 0)
        {
            ReleaseOverflow();
        }

        WriteHead = 0;
        WriteTail = 0;
        WriteInFlight = 0;
        ZcNotifPending = 0;

        // Only the call that actually disarms the flush signals: a second SetResult throws on the
        // reactor thread and crashes the process. Disarmed before the in-progress guard is released
        // (DeliverFlush releases it), so a flush that takes the guard finds the state idle and arms,
        // where it used to find it still armed and be refused with "FlushAsync already armed".
        if (Interlocked.Exchange(ref _flushArmed, 0) != 0)
        {
            DeliverFlush();
        }
        else
        {
            Volatile.Write(ref _flushInProgress, 0);
        }
    }

#region IValueTaskSource

    void IValueTaskSource.GetResult(short token)
    {
        if (token != (short)Volatile.Read(ref _generation))
        {
            return;
        }

        _flushSignal.GetResult(_flushSignal.Version);
    }

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token)
    {
        if (token != (short)Volatile.Read(ref _generation))
        {
            return ValueTaskSourceStatus.Succeeded;
        }

        return _flushSignal.GetStatus(_flushSignal.Version);
    }

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        if (token != (short)Volatile.Read(ref _generation))
        {
            continuation(state);

            return;
        }
        // Completes on the reactor thread only - strip the context-post so resumes stay inline.
        _flushSignal.OnCompleted(continuation, state, _flushSignal.Version,
            flags & ~ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
    }

#endregion
}
