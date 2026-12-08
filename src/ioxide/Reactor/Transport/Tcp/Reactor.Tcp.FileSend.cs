using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// What a file send needs of the reactor (<see cref="TcpConnection.SendFileAsync"/>): its pipes, and the splices and the
/// wait for room in the socket, as client ops, so the stop cancels them and waits for them as it does for any other.
/// </summary>
public sealed unsafe partial class Reactor
{
    // A pipe a file send splices through: the file's pages go in at one end, and out to the socket at the other.
    internal readonly record struct SplicePipe(int Read, int Write);

    // Made as sends need them, and kept, empty, until the stop.
    private Stack<SplicePipe>? _pipes;

    // What a pipe is asked to hold: a large file goes in few steps, and measured, 1 MiB costs more CPU per byte than this.
    // The kernel counts every pipe's pages against the user's fs.pipe-user-pages-soft: past it, it gives a new pipe two
    // pages and grows none, and sends go in smaller steps.
    internal const int PipeBytes = 256 << 10;

    // The most a reactor makes, one per file send in flight: a splice into a full socket holds an io-wq worker, a kernel
    // thread, for as long as the client takes, and each pipe 64 pages of the user's pipe budget.
    internal const int MaxPipes = 32;

    // Pooled or held by a send.
    private int _pipesMade;

    // 0; -EAGAIN while as many as the reactor makes are held; or the negative errno of the pipe that couldn't be made.
    internal int RentPipe(out SplicePipe pipe)
    {
        if (_pipes is not null && _pipes.TryPop(out pipe))
        {
            return 0;
        }

        pipe = default;
        if (_pipesMade == MaxPipes)
        {
            return -EAGAIN;
        }

        int* fds = stackalloc int[2];
        if (pipe2(fds, O_CLOEXEC | O_NONBLOCK) < 0)
        {
            return -Marshal.GetLastPInvokeError();
        }
        fcntl(fds[1], F_SETPIPE_SZ, PipeBytes);   // a pipe it refuses to grow takes the file in smaller steps
        pipe = new SplicePipe(fds[0], fds[1]);
        _pipesMade++;
        return 0;
    }

    // One still holding bytes is closed: the next send would put them on another connection.
    internal void ReturnPipe(SplicePipe pipe, bool empty)
    {
        if (empty)
        {
            (_pipes ??= new Stack<SplicePipe>()).Push(pipe);
            return;
        }
        _pipesMade--;
        close(pipe.Read);
        close(pipe.Write);
    }

    private void ClosePipes()
    {
        while (_pipes is not null && _pipes.TryPop(out SplicePipe pipe))
        {
            close(pipe.Read);
            close(pipe.Write);
        }
    }

    // Up to length bytes of fdIn, from offIn (-1 for a pipe), into fdOut. Reactor thread only.
    internal void SubmitSplice(int fdIn, long offIn, int fdOut, int length, IRingCompletion completion)
    {
        ObjectDisposedException.ThrowIf(_stopRequested, this);
        int slot = AllocOpSlot(completion);
        IoUringSqe* sqe = GetSqeOrFlush();
        Unsafe.InitBlockUnaligned(sqe, 0, 64);
        sqe->opcode       = IORING_OP_SPLICE;
        sqe->fd           = fdOut;
        sqe->off          = ulong.MaxValue;   // off_out: a pipe and a socket have none
        sqe->addr         = (ulong)offIn;     // splice_off_in
        sqe->len          = (uint)length;
        sqe->splice_fd_in = fdIn;
        sqe->user_data    = Tag(KindClient, 0, slot);
    }

    // Completes once the socket has room, or has ended. Reactor thread only.
    internal void SubmitPollOut(int fd, IRingCompletion completion)
    {
        ObjectDisposedException.ThrowIf(_stopRequested, this);
        int slot = AllocOpSlot(completion);
        IoUringSqe* sqe = GetSqeOrFlush();
        Unsafe.InitBlockUnaligned(sqe, 0, 64);
        sqe->opcode    = IORING_OP_POLL_ADD;
        sqe->fd        = fd;
        sqe->op_flags  = POLLOUT;   // poll32_events, oneshot
        sqe->user_data = Tag(KindClient, 0, slot);
    }

    // The socket refused a file send's bytes: the connection ends as after a send that failed, and keeps its descriptor
    // until the file send's own end (FinishSend).
    internal void FileSendFailed(TcpConnection conn)
    {
        SubmitCancel(Tag(KindTcpRecv, (ushort)conn.TagGen, conn.Slot));   // the multishot recv is still armed
        conn.CloseAfterSend = true;
        conn.SuppressWriteShutdown();
        conn.MarkClosed();
    }
}
