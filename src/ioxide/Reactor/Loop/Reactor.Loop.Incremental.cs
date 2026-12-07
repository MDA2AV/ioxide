using System.Runtime.InteropServices;
using ioxide.utils;
using static ioxide.Native;

namespace ioxide;

// Loop - Incremental, Ring per connection

/// <summary>
/// Incremental-buffer (IOU_PBUF_RING_INC) path: each connection gets its own buffer ring, and one
/// buffer accumulates its byte stream across many recvs. A buffer recycles only when the kernel is
/// done appending AND the handler returned every slice. Selected by ServerConfig.Incremental.
/// </summary>
public sealed unsafe partial class Reactor
{
    private Stack<ushort>?  _freeGids;
    private Mpsc<ulong>? _returnQInc;

    private void InitIncremental()
    {
        // GID 1 reserved; per-conn GIDs 2..MaxConnections+1.
        _freeGids = new Stack<ushort>(_maxConnections);
        for (int g = _maxConnections + 1; g >= 2; g--)
        {
            _freeGids.Push((ushort)g);
        }

        _returnQInc = new Mpsc<ulong>(1 << 16);
        _freeGidCount = _maxConnections;
    }

    // Gids neither taken nor promised to a connection on its way here: never more than are in the stack. Any thread.
    private int _freeGidCount;

    private bool TryReserveGid()
    {
        if (Interlocked.Decrement(ref _freeGidCount) >= 0)
        {
            return true;
        }
        Interlocked.Increment(ref _freeGidCount);
        return false;
    }

    private void UnreserveGid() => Interlocked.Increment(ref _freeGidCount);

    private ushort AllocGid() => _freeGids!.Pop();

    private void FreeGid(ushort gid)
    {
        _freeGids!.Push(gid);
        UnreserveGid();   // past the push: whoever reserves it next finds it there
    }

    // reserved: its gid was, when its move began (TryReserveGid).
    private bool SetupConnectionBufRing(TcpConnection conn, bool reserved = false)
    {
        if (!reserved && !TryReserveGid())
        {
            return false;   // at the gid cap (MaxConnections concurrent), where AllocGid would throw (#92)
        }

        ushort gid = AllocGid();
        int entries = _connBufRingEntries;

        // Allocations are reused across pool lives; only the kernel registration is per-life.
        if (conn.BufRing == null)
        {
            conn.BufRing = (byte*)NativeMemory.AlignedAlloc((nuint)entries * 16, (nuint)Environment.SystemPageSize);   // as the shared ring
        }
        NativeMemory.Clear(conn.BufRing, (nuint)entries * 16);

        if (conn.BufSlab == null)
        {
            conn.BufSlab = (byte*)NativeMemory.AlignedAlloc((nuint)entries * (nuint)_incRecvBufferSize, 64);
        }

        conn.CumOffset  ??= new int[entries];
        conn.RefCount   ??= new int[entries];
        conn.KernelDone ??= new bool[entries];
        Array.Clear(conn.CumOffset, 0, entries);
        Array.Clear(conn.RefCount, 0, entries);
        Array.Clear(conn.KernelDone, 0, entries);

        var reg = new io_uring_buf_reg
        {
            ring_addr    = (ulong)conn.BufRing,
            ring_entries = (uint)entries,
            bgid         = gid,
            flags        = IOU_PBUF_RING_INC,
        };
        int ret = io_uring_register(_ring.Fd, IORING_REGISTER_PBUF_RING, &reg, 1);
        if (ret == -ENOMEM)
        {
            // Out of locked memory is the host's limit, not a fault: the accept sheds this connection, and one given here
            // goes back.
            if (!reserved)
            {
                ReportNoLockedMemory();
            }
            FreeGid(gid);
            return false;
        }
        if (ret < 0)
        {
            FreeGid(gid);   // as for ENOMEM: the caller sheds the connection or sends it back
            throw new InvalidOperationException($"register pbuf_ring (inc) failed with errno {-ret}, gid={gid}");
        }

        conn.Bgid            = gid;
        conn.BufRingMask     = (uint)(entries - 1);
        conn.IncrementalMode = true;

        FillBufRing(conn.BufRing, (uint)entries, conn.BufSlab, _incRecvBufferSize);
        return true;
    }

    private void ReportNoLockedMemory()
        => Console.Error.WriteLine($"[r{_id}] IOX-TCP-006 connection shed: registering its buffer ring failed with ENOMEM (raise RLIMIT_MEMLOCK, `ulimit -l`)");

    private void TeardownConnectionBufRing(TcpConnection conn)
    {
        if (conn.IncrementalMode)
        {
            // Recycle() cancelled the multishot recv first, or a move did and saw it end, so the
            // kernel won't select from this group again before unregister.
            var reg = new io_uring_buf_reg { bgid = conn.Bgid };
            io_uring_register(_ring.Fd, IORING_UNREGISTER_PBUF_RING, &reg, 1);
            FreeGid(conn.Bgid);
        }
        // Allocations stay for pool reuse.
    }

    // Re-add a fully-consumed buffer to its connection's ring. Reactor-thread-only.
    private void ReturnConnectionBuffer(TcpConnection conn, ushort bid)
    {
        conn.CumOffset![bid]  = 0;
        conn.RefCount![bid]   = 0;
        conn.KernelDone![bid] = false;

        ushort tail = Volatile.Read(ref *(ushort*)(conn.BufRing + 14));
        WriteBufRingEntry(conn.BufRing, tail & conn.BufRingMask, conn.BufSlab, _incRecvBufferSize, bid);
        Volatile.Write(ref *(ushort*)(conn.BufRing + 14), (ushort)(tail + 1));
        _starvedRingRefilled = true;   // lets the loop restart a recv parked on this ring (#93)
    }

    // Return queue payload: slot in the high 32 bits, gen in the next 16, bid in the low 16.
    private static ulong PackReturn(int slot, ushort gen, ushort bid)
        => ((ulong)(uint)slot << 32) | ((ulong)gen << 16) | bid;

    private static void UnpackReturn(ulong packed, out int slot, out ushort gen, out ushort bid)
    {
        slot = (int)(packed >> 32);
        gen  = (ushort)((packed >> 16) & 0xFFFF);
        bid  = (ushort)(packed & 0xFFFF);
    }

    // Safe from any thread. Not for callers outside the runtime, which have no slot to give: a handler
    // returns through TcpConnection.ReturnBuffer.
    internal void EnqueueReturnQIncremental(int slot, ushort gen, ushort bid)
    {
        if (Environment.CurrentManagedThreadId == _reactorThreadId)
        {
            ApplyReturnIncremental(slot, gen, bid);
            return;
        }
        ulong packed = PackReturn(slot, gen, bid);
        SpinWait sw = default;
        while (!_returnQInc!.TryEnqueue(packed))
        {
            // Nothing drains the queue past the stop.
            if (_postsClosed)
            {
                return;
            }
            sw.SpinOnce();
        }
        Wake();
    }

    private void DrainReturnQIncremental()
    {
        while (_returnQInc!.TryDequeue(out ulong packed))
        {
            UnpackReturn(packed, out int slot, out ushort gen, out ushort bid);
            ApplyReturnIncremental(slot, gen, bid);
        }
    }

    private void ApplyReturnIncremental(int slot, ushort gen, ushort bid)
    {
        // The gen check also rejects stale returns from a reused slot's previous life.
        TcpConnection? conn = ConnAt(slot, gen);
        if (conn is not { IncrementalMode: true })
        {
            return;
        }

        conn.RefCount![bid]--;
        if (conn.RefCount[bid] <= 0 && conn.KernelDone![bid])
        {
            ReturnConnectionBuffer(conn, bid);
        }
    }

    private void DispatchIncremental(in IoUringCqe cqe)
    {
        byte   kind = (byte)(cqe.user_data >> KindShift);
        ushort gen  = (ushort)(cqe.user_data >> GenShift);
        int    low  = (int)(uint)cqe.user_data;
        bool   more = (cqe.flags & IORING_CQE_F_MORE) != 0;

        switch (kind)
        {
            case KindTcpRecv:
                OnTcpRecvCompletionIncremental(low, gen, cqe.res, cqe.flags);
                return;

            case KindTcpSend:
                OnSendCompletion(low, gen, cqe.res, cqe.flags);
                return;

            case KindClient:
                OnClientCompletion(low, cqe.res);
                return;

            case KindTcpAccept:
                OnTcpAcceptCompletion(low, cqe.res, more);
                return;

            case KindUdpRecv:
                OnUdpRecvCompletion(low, cqe.res, cqe.flags);
                return;

            case KindUdpSend:
                OnUdpSendCompletion(low, cqe.res);
                return;

            case KindWake:
                OnWakeCompletion(more);
                return;

            case KindCancel:
                return;
        }
    }
}
