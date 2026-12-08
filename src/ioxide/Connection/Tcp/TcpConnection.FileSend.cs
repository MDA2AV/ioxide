using System.Threading.Tasks.Sources;

namespace ioxide;

/// <summary>
/// The connection's file-send facet: a file's bytes go from the page cache to the socket through a pipe
/// (IORING_OP_SPLICE), behind what was written before them, and never through the process. Not an unsafe part, so its
/// off-reactor path can await.
/// </summary>
public sealed partial class TcpConnection
{
    private const int EAGAIN = 11;

    private FileSend? _fileSend;

    // From the call to its end: a send of the connection's own, which a move waits for.
    private bool SendingFile => _fileSend is { Busy: true };

    /// <summary>
    /// Send what was written since the last flush, then <paramref name="count"/> bytes of <paramref name="fileFd"/> from
    /// <paramref name="fileOffset"/>, which never pass through the process: IORING_OP_SPLICE takes them from the page
    /// cache into a pipe and from the pipe into the socket, on this connection's reactor, resumed inline. Under kTLS
    /// transmit the kernel encrypts the pages as it takes them, one pass over the bytes where a read and a send make two.
    /// Completes once the file's bytes are in the socket: what is written after it goes out after them.
    ///
    /// Until it completes it is a flush: a write, a flush, a file read or another file send is refused, the connection's
    /// FIN waits for it and so does a move (<see cref="TcpOptions.Rebalance"/>), and <see cref="TcpOptions.SendTimeoutMs"/>
    /// bounds the whole of it. Each splice runs in a kernel io-wq worker, two per step of up to 256 KiB (a pipe), and one
    /// into a socket that is full waits there until the peer has taken the step: a client that reads slowly holds a
    /// worker while it does, which the send clock bounds, never the reactor. A small file costs more this way than
    /// <see cref="ReadFileAsync"/> and a flush, a large one less. The descriptor has to stay open until it completes; a
    /// file descriptor is read at the offset given, its own position untouched.
    ///
    /// <b>Cleartext only</b>, as <see cref="ReadFileAsync"/>: a plain connection, or a TLS connection whose records the
    /// kernel makes (<c>TlsSession.KernelTx</c>, not the option). Where BoringSSL encrypts, the file would go out in the
    /// clear: read it into a buffer and write it through the session.
    /// </summary>
    /// <returns>
    /// The bytes of the file sent: <paramref name="count"/>, or fewer if the file ends first. Or a negative errno: the
    /// file's own (-EBADF for a bad descriptor, -EINVAL for one the kernel can't splice from) or the pipe's (-EMFILE with
    /// no descriptor left for one), and the connection goes on; or -EPIPE (-32) once the connection has closed, its
    /// reactor's stop included: nothing more of the file goes out then. After a negative result, what was sent of the
    /// file is unknown.
    /// </returns>
    /// <exception cref="InvalidOperationException">A flush, a file read or another file send is in flight.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="fileOffset"/> or <paramref name="count"/> is negative.
    /// </exception>
    /// <exception cref="OutOfMemoryException">
    /// What was written spilled past the slab, and its send can't be built.
    /// </exception>
    public ValueTask<long> SendFileAsync(int fileFd, long fileOffset, long count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(fileOffset);
        ArgumentOutOfRangeException.ThrowIfNegative(count);

        if (!Reactor.OnReactorThread)
        {
            return SendFileOnReactorAsync(fileFd, fileOffset, count);
        }

        if (Volatile.Read(ref _closed) == 1)
        {
            if (!FlushSubmitted)
            {
                DropStaged();   // nothing would ever send it
            }
            return new ValueTask<long>(-EPIPE);
        }

        if (_fileRead.InFlight)
        {
            throw new InvalidOperationException("A file read is in flight on this connection.");
        }

        if (Interlocked.Exchange(ref _flushInProgress, 1) == 1)
        {
            throw new InvalidOperationException("Cannot write while flush is in progress.");
        }

        FileSend send = _fileSend ??= new FileSend(this);
        ValueTask<long> pending = send.Begin(fileFd, fileOffset, count);
        bool head;
        try
        {
            head = ArmFlush(send, out _);   // what was written goes first; its end starts the file (FileSend.OnFlushDone)
        }
        catch
        {
            send.Abandon();
            throw;
        }
        if (!head)
        {
            send.SendFile();
        }
        return pending;
    }

    // Off the connection's reactor, or on one it is leaving: the send starts where the connection is served.
    private async ValueTask<long> SendFileOnReactorAsync(int fileFd, long fileOffset, long count)
    {
        try
        {
            await new ReactorSwitch(RingHost);
        }
        catch (ObjectDisposedException)
        {
            return -EPIPE;   // its reactor has stopped, which closed it
        }
        return await SendFileAsync(fileFd, fileOffset, count);
    }

    /// <summary>
    /// A file send: the flush of what was written before it (Head), then a pipe from the reactor's and, until the file's
    /// bytes are all out, the file into the pipe (Reading) and the pipe into the socket (Writing), whose worker waits for
    /// room in it, each a client op on the reactor; a splice cut short (its worker signalled) waits for room on the ring
    /// (Waiting) and goes on. From the head's end to its own it holds the connection's flush in the kernel's state, so the
    /// connection's end keeps the descriptor until it is over and FinishSend completes it, as for a send. Kept with the
    /// connection object for its later lives.
    /// </summary>
    private sealed class FileSend(TcpConnection conn) : IValueTaskSource<long>, IRingCompletion, IFlushListener
    {
        private const int Idle = 0, Head = 1, Reading = 2, Writing = 3, Waiting = 4;

        private ManualResetValueTaskSourceCore<long> _core = new()
        {
            RunContinuationsAsynchronously = false,
        };

        private int _step;
        private int _fd;
        private long _offset;
        private long _left;
        private long _sent;
        private long _result;
        private Reactor.SplicePipe _pipe;
        private bool _piped;
        private int _inPipe;

        internal bool Busy => _step != Idle;

        internal ValueTask<long> Begin(int fd, long offset, long count)
        {
            _fd = fd;
            _offset = offset;
            _left = count;
            _sent = 0;
            _step = Head;
            _core.Reset();
            return new ValueTask<long>(this, _core.Version);
        }

        // The head's flush couldn't be armed, and the call throws.
        internal void Abandon() => _step = Idle;

        // Reactor thread, with the connection in its table: the head is out, or there was none.
        internal void SendFile()
        {
            conn._flushListener = this;
            Volatile.Write(ref conn.FlushArmedMs, conn._reactor.NowMs);   // the send clock, for the whole file
            Volatile.Write(ref conn._flushInProgress, 1);
            Volatile.Write(ref conn._flushArmed, 2);

            if (_left > 0)
            {
                int made = conn._reactor.RentPipe(out _pipe);
                if (made < 0)
                {
                    End(made);
                    return;
                }
                _piped = true;
            }
            Read();
        }

        private void Read()
        {
            if (_left == 0)
            {
                End(_sent);
                return;
            }
            _step = Reading;
            Submit(_fd, _offset, _pipe.Write, (int)Math.Min(_left, Reactor.PipeBytes));
        }

        private void Write()
        {
            _step = Writing;
            Submit(_pipe.Read, -1, conn.ClientFd, _inPipe);
        }

        private void Submit(int fdIn, long offIn, int fdOut, int length)
        {
            try
            {
                conn._reactor.SubmitSplice(fdIn, offIn, fdOut, length, this);
            }
            catch (ObjectDisposedException)
            {
                End(-EPIPE);   // the reactor stops, and closes the connection
            }
        }

        // A splice's or the wait's completion. A negative result moved nothing, so what the pipe holds is always known.
        public void Complete(int result)
        {
            if (_step == Reading && result > 0)
            {
                _inPipe = result;
                _offset += result;
                _left -= result;
            }
            else if (_step == Writing && result > 0)
            {
                _inPipe -= result;
                _sent += result;
            }

            if (conn.IsClosed)
            {
                End(-EPIPE);
                return;
            }

            switch (_step)
            {
                case Reading when result > 0:
                    Write();
                    return;
                case Reading:
                    End(result == 0 ? _sent : result);   // the end of the file, or its error
                    return;
                case Writing when _inPipe == 0:
                    Read();
                    return;
                case Writing when result > 0 || result == -EAGAIN:
                    Wait();   // cut short: on once the socket has room
                    return;
                case Waiting when result > 0:
                    Write();   // room, or the socket's end, which the splice reports
                    return;
                default:
                    conn._reactor.FileSendFailed(conn);   // the socket's end, or a page in the pipe it couldn't take
                    End(-EPIPE);
                    return;
            }
        }

        private void Wait()
        {
            _step = Waiting;
            try
            {
                conn._reactor.SubmitPollOut(conn.ClientFd, this);
            }
            catch (ObjectDisposedException)
            {
                End(-EPIPE);
            }
        }

        // The pipe goes back first, so the send this completes can take it again at once.
        private void End(long result)
        {
            _result = result;
            _step = Idle;
            if (_piped)
            {
                _piped = false;
                conn._reactor.ReturnPipe(_pipe, _inPipe == 0);
                _inPipe = 0;
            }
            conn._reactor.FinishSend(conn);
        }

        void IFlushListener.OnParking()
        {
            // The value task was readied by Begin.
        }

        // The head's flush is over, or the file's send, or the connection closed under either: then the caller goes now,
        // and a step still in flight ends the file's send when it completes.
        void IFlushListener.OnFlushDone()
        {
            if (_step == Head)
            {
                if (!conn.IsClosed)
                {
                    SendFile();
                    return;
                }
                _step = Idle;
            }
            _core.SetResult(conn.IsClosed ? -EPIPE : _result);
        }

        long IValueTaskSource<long>.GetResult(short token) => _core.GetResult(token);

        ValueTaskSourceStatus IValueTaskSource<long>.GetStatus(short token) => _core.GetStatus(token);

        void IValueTaskSource<long>.OnCompleted(Action<object?> continuation, object? state, short token,
            ValueTaskSourceOnCompletedFlags flags)
            => _core.OnCompleted(continuation, state, token, flags & ~ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
    }
}
