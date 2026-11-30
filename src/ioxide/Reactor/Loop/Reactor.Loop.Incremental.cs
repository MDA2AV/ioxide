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
    private Mpsc<IncrementalReturn>? _returnQInc;

    private void InitIncremental()
    {
        // GID 1 reserved; per-conn GIDs 2..MaxConnections+1.
        _freeGids = new Stack<ushort>(_maxConnections);
        for (int g = _maxConnections + 1; g >= 2; g--)
        {
            _freeGids.Push((ushort)g);
        }

        _returnQInc = new Mpsc<IncrementalReturn>(1 << 16);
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
        => Console.Error.WriteLine($"[r{_id}] connection shed: registering its buffer ring failed with ENOMEM (raise RLIMIT_MEMLOCK, `ulimit -l`)");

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
        _starvedRingRefilled = true;   // lets the loop restart a recv parked on -ENOBUFS on this ring (#93)
    }

    // A buffer handed back from another thread, and whose it is: the slot, and the whole of its tag's generation
    // (ApplyReturnIncremental), which with the buffer id is more than a ulong holds.
    internal struct IncrementalReturn
    {
        public int Slot;
        public int TagGen;
        public ushort Bid;
    }

    // Safe from any thread. Not for callers outside the runtime, which have no slot to give: a handler
    // returns through TcpConnection.ReturnBuffer.
    internal void EnqueueReturnQIncremental(int slot, int tagGen, ushort bid)
    {
        if (Environment.CurrentManagedThreadId == _reactorThreadId)
        {
            ApplyReturnIncremental(slot, tagGen, bid);
            return;
        }
        var entry = new IncrementalReturn { Slot = slot, TagGen = tagGen, Bid = bid };
        SpinWait sw = default;
        while (!_returnQInc!.TryEnqueue(entry))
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
        while (_returnQInc!.TryDequeue(out IncrementalReturn entry))
        {
            ApplyReturnIncremental(entry.Slot, entry.TagGen, entry.Bid);
        }
    }

    private void ApplyReturnIncremental(int slot, int tagGen, ushort bid)
    {
        // The tag rejects a return from a life that is over, by all of it rather than the 16 bits a completion's carries
        // (ConnAt): a completion is stale for a pass at most, but a buffer can come back any time after its life, and
        // 65,536 connections later the slot's tenant, which can be the same object, has the same low 16 (#668).
        TcpConnection?[] slots = _slots;
        TcpConnection? conn = (uint)slot < (uint)slots.Length ? slots[slot] : null;
        if (conn is not { IncrementalMode: true } || conn.TagGen != tagGen)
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
