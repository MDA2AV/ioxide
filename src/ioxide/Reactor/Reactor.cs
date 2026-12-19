using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using static ioxide.Native;

namespace ioxide;

/// <summary>
/// One reactor = one thread + one io_uring + one SO_REUSEPORT listener + one connection table.
/// The reactor thread is the sole writer of the SQ, the buf_ring, and the connection table;
/// off-reactor handlers reach it through MPSC queues woken by an eventfd poll.
/// </summary>
public sealed unsafe partial class Reactor
{
    private readonly int _id;

    /// <summary>
    /// This reactor's position in the fleet - the <c>id</c> it was constructed with, in
    /// <c>0 .. ShardCount-1</c>. QUIC stamps it into the connection ids it mints so the kernel can
    /// steer a connection's datagrams back here after the client changes address.
    /// </summary>
    public int ShardIndex => _id;

    /// <summary>How many reactors share this server's ports (<see cref="ServerConfig.ReactorCount"/>).</summary>
    public int ShardCount => _config.ReactorCount;
    private Ring _ring = null!;   // created on the reactor thread (DEFER_TASKRUN requires same-thread setup+enter); null for good if the kernel refuses it

    /// <summary>Whether the kernel is holding completions the CQ had no room for. Reactor thread only.</summary>
    internal bool CqOverflowed => _ring.CqOverflowed;

    // The connections this reactor holds, by slot: the number Track gives one at accept, which the tags
    // of its operations carry and their completions bring back. Not by descriptor: those are numbered
    // across the process, so a table by descriptor is as long as the highest one open anywhere, on every
    // reactor, for the few that are its own. This one is as long as the most it has held at once.
    private TcpConnection?[] _slots = new TcpConnection?[1024];
    private int _slotsUsed;                            // handed out at least once; the table is empty past it
    private readonly Stack<int> _freeSlots = new();    // the last one freed is the first one taken

    // The response-send strategy from config (ZeroCopySend), copied per-connection at accept into
    // TcpConnection.UseZc.
    private readonly bool _zeroCopySend;

    // TcpOptions.SendWaitAll as op_flags, bound per connection at accept (TcpConnection.SendOpFlags).
    private readonly uint _sendOpFlags;

    private readonly ushort _port;
    private readonly uint _ringEntries;
    private readonly uint _recvBufferSize;

    // user_data: [63:56] kind | [47:32] connection generation | [31:0] connection slot (recv, send),
    // listening fd (accept) or client-op slot. The generation makes straggler CQEs from a reused
    // slot detectable as stale.
    private const int  KindShift  = 56;
    private const int  GenShift   = 32;
    private const byte KindTcpAccept = 1;
    private const byte KindTcpRecv   = 2;
    private const byte KindTcpSend   = 3;
    private const byte KindWake      = 4;
    private const byte KindClient    = 5;   // low 32 bits = op slot (Reactor.RingHost.cs)
    private const byte KindCancel    = 6;
    private const byte KindUdpRecv   = 8;   // low 32 bits = recv-slot index (Reactor.Udp.cs)
    private const byte KindUdpSend   = 9;   // low 32 bits = send-slot index (Reactor.Udp.cs)

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong Tag(byte kind, ushort gen, int low)
        => ((ulong)kind << KindShift) | ((ulong)gen << GenShift) | (uint)low;

    // Shared provided-buffer ring (one per reactor).
    private const ushort BgId = 1;
    private readonly uint _bufferRingEntries;   // power of two
    private byte*  _bufRing;                   // io_uring_buf_ring (kernel-shared)
    private byte*  _bufSlab;
    private uint   _bufRingMask;
    private ushort _bufRingTail;

    // Transport settings resolved once. _tcp / _udp are always non-null so the sizing knobs stay
    // readable; _tcpEnabled records whether the config actually asked for TCP.
    private readonly TcpOptions _tcp;
    private readonly bool _tcpEnabled;
    private readonly UdpOptions _udp;

    // TcpConnection pool, reactor-thread-only. PoolMax × WriteSlabSize × ReactorCount bounds
    // the reserved native memory.
    private readonly int _poolMax;
    private readonly Stack<TcpConnection> _pool;

    // Accepted and not yet recycled, in the table or not: a stop runs on until none is left.
    private int TcpLive => _slotsUsed - _freeSlots.Count;

    // Every TcpConnection life on this reactor takes the next value, so two lives never share a generation.
    private int _tcpGeneration;

    // Shared ring: where a connection's recv pauses (TcpOptions.RecvQueuePauseAt), and where it is armed again, which its
    // reader looks at too (RecvQueueResumeAt).
    private readonly int _recvQueuePauseAt;
    private readonly int _recvQueueResumeAt;
    internal int RecvQueueResumeAt => _recvQueueResumeAt;

    // Incremental-mode sizing (see Reactor.Incremental.cs).
    private readonly int  _maxConnections;       // one bgid per active connection
    private readonly int  _connBufRingEntries;
    private readonly uint _incRecvBufferSize;

    // The kernel takes a provided-buffer ring of a power of two below 65536 entries.
    private const int MaxBufRingEntries = 32768;

    // Per-connection gids run 2..MaxConnections+1 in a ushort; one more wraps onto 0 and 1, the UDP and
    // shared rings' ids.
    private const int MaxIncrementalConnections = ushort.MaxValue - 1;

    // Transient io_uring_enter errnos, and ETIME: a bounded wait that ran out.
    private const int EINTR  = 4;
    private const int EAGAIN = 11;
    private const int EBUSY  = 16;
    private const int ETIME  = 62;

    public Reactor(int id, ServerConfig config)
    {
        _id = id;
        _config = config;

        _tcpEnabled = config.Tcp is not null;
        _tcp = config.Tcp ?? new TcpOptions();
        _udp = config.Udp ?? new UdpOptions();

        _port = _tcp.Port;
        _ringEntries = config.RingEntries;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(config.OpSlots);

        // Here rather than at first use, which for most of these is the first accept, inside CQE
        // dispatch, where a bad value ends or hangs the reactor (#102).
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_tcp.WriteSlabSize, "config.Tcp.WriteSlabSize");
        if (_tcp.AcceptBalance is { } balance)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(balance.StartAfterMs, "config.Tcp.AcceptBalance.StartAfterMs");
            ArgumentOutOfRangeException.ThrowIfNegative(balance.MinLifetimeMs, "config.Tcp.AcceptBalance.MinLifetimeMs");
            ThrowUnlessPercent(balance.BusyFromPercent, "config.Tcp.AcceptBalance.BusyFromPercent");
            ThrowUnlessPercent(balance.UnderMeanPercent, "config.Tcp.AcceptBalance.UnderMeanPercent");
            ThrowUnlessPercent(balance.LighterByPercent, "config.Tcp.AcceptBalance.LighterByPercent");
            ThrowUnlessPercent(balance.FillPercent, "config.Tcp.AcceptBalance.FillPercent");
            ThrowUnlessPercent(balance.MinFreeBuffersPercent, "config.Tcp.AcceptBalance.MinFreeBuffersPercent");
            if (!Enum.IsDefined(balance.Reading))
            {
                throw new ArgumentOutOfRangeException("config.Tcp.AcceptBalance.Reading", balance.Reading, "not a LoadReading");
            }
        }
        if (config.Incremental is { } incremental)
        {
            ThrowUnlessPow2(incremental.RecvSlots, "config.Incremental.RecvSlots");
            ArgumentOutOfRangeException.ThrowIfGreaterThan(incremental.RecvSlots, MaxBufRingEntries, "config.Incremental.RecvSlots");
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(incremental.RecvBufferSize, "config.Incremental.RecvBufferSize");
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(incremental.MaxConnections, "config.Incremental.MaxConnections");
            ArgumentOutOfRangeException.ThrowIfGreaterThan(incremental.MaxConnections, MaxIncrementalConnections, "config.Incremental.MaxConnections");
        }
        else
        {
            ThrowUnlessPow2(config.RecvSlots, "config.RecvSlots");
            ArgumentOutOfRangeException.ThrowIfGreaterThan(config.RecvSlots, MaxBufRingEntries, "config.RecvSlots");
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(config.RecvBufferSize, "config.RecvBufferSize");

            // The shared ring's receive queue; a ring per connection sizes its own. The recv pauses at RecvQueuePauseAt
            // queued and is armed again at RecvQueueResumeAt: 0 < resume < pause < entries.
            ThrowUnlessPow2(_tcp.RecvQueueEntries, "config.Tcp.RecvQueueEntries");
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_tcp.RecvQueueResumeAt, "config.Tcp.RecvQueueResumeAt");
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(_tcp.RecvQueuePauseAt, _tcp.RecvQueueResumeAt, "config.Tcp.RecvQueuePauseAt");
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(_tcp.RecvQueuePauseAt, _tcp.RecvQueueEntries, "config.Tcp.RecvQueuePauseAt");
        }

        // The UDP ring rounds this up to a power of two, which past 32768 is more than the kernel takes.
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_udp.RecvSlots, "config.Udp.RecvSlots");
        ArgumentOutOfRangeException.ThrowIfGreaterThan(_udp.RecvSlots, MaxBufRingEntries, "config.Udp.RecvSlots");

        _opTargets = new IRingCompletion?[config.OpSlots];
        _opFree = new int[config.OpSlots];
        for (int i = 0; i < _opFree.Length; i++)
        {
            _opFree[i] = _opFree.Length - 1 - i;
        }
        _opFreeTop = _opFree.Length;
        _incremental = config.Incremental is not null;
        _recvBufferSize = (uint)config.RecvBufferSize;
        _bufferRingEntries = (uint)config.RecvSlots;
        _poolMax = _tcp.PoolMax;
        IncrementalOptions inc = config.Incremental ?? new IncrementalOptions();
        _maxConnections = inc.MaxConnections;
        _connBufRingEntries = inc.RecvSlots;
        _incRecvBufferSize = (uint)inc.RecvBufferSize;
        _pool = new Stack<TcpConnection>(_tcp.PoolMax);
        _zeroCopySend = _tcp.ZeroCopySend;
        _sendOpFlags = _tcp.SendWaitAll ? MSG_WAITALL : 0;
        _readTimeoutMs = _tcp.ReadTimeoutMs;
        _sendTimeoutMs = _tcp.SendTimeoutMs;
        _recvQueuePauseAt = _tcp.RecvQueuePauseAt;
        _recvQueueResumeAt = _tcp.RecvQueueResumeAt;
        InitAcceptBalance();
    }

    private static void ThrowUnlessPow2(int value, string paramName)
    {
        if (!BitOperations.IsPow2(value))
        {
            throw new ArgumentOutOfRangeException(paramName, value, $"{paramName} ('{value}') must be a power of two.");
        }
    }

    private static void ThrowUnlessPercent(int value, string paramName)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(value, paramName);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(value, 100, paramName);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private TcpConnection? ConnAt(int slot, ushort gen)
    {
        TcpConnection?[] slots = _slots;
        TcpConnection? conn = (uint)slot < (uint)slots.Length ? slots[slot] : null;
        return conn != null && (ushort)conn.Generation == gen ? conn : null;
    }

    // Reactor thread: a connection is constructed at accept and cleared at recycle.
    internal int NextTcpGeneration() => ++_tcpGeneration;

    // A slot for the connection, which keeps it until it is recycled.
    private void Track(TcpConnection conn)
    {
        if (!_freeSlots.TryPop(out int slot))
        {
            if (_slotsUsed == _slots.Length)
            {
                Array.Resize(ref _slots, _slotsUsed * 2);
            }
            slot = _slotsUsed++;
        }
        conn.Slot = slot;
        _slots[slot] = conn;
    }

    // Out of the table, so no completion finds it. It keeps its slot until Recycle frees it.
    private void Untrack(TcpConnection conn) => _slots[conn.Slot] = null;

    // Writes addr, len and bid only: bytes 14-15 of entry 0 are the ring's tail.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteBufRingEntry(byte* ring, uint index, byte* slab, uint bufferSize, ushort bid)
    {
        byte* entry = ring + index * 16;
        *(ulong*)(entry + 0)   = (ulong)(slab + bid * (nuint)bufferSize);
        *(uint*)(entry + 8)    = bufferSize;
        *(ushort*)(entry + 12) = bid;
    }

    private static void FillBufRing(byte* ring, uint entries, byte* slab, uint bufferSize)
    {
        for (ushort bid = 0; bid < entries; bid++)
        {
            WriteBufRingEntry(ring, bid, slab, bufferSize, bid);
        }
        Volatile.Write(ref *(ushort*)(ring + 14), (ushort)entries);
    }

    // Stage a buffer without publishing; batch drains publish once for N buffers.
    private void ReturnBufferLocal(ushort bid)
    {
        WriteBufRingEntry(_bufRing, _bufRingTail & _bufRingMask, _bufSlab, _recvBufferSize, bid);
        _bufRingTail++;
        _returnedBuffers++;   // lets the loop restart a recv parked on -ENOBUFS for it (#93)
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void PublishBufRingTail()
    {
        Volatile.Write(ref *(ushort*)(_bufRing + 14), _bufRingTail);
    }

    // Reactor-thread-only; off-reactor callers use EnqueueReturnQ.
    internal void ReturnBufferDirect(ushort bid)
    {
        ReturnBufferLocal(bid);
        PublishBufRingTail();
    }

    // SQE producers - reactor-thread-only.
    private IoUringSqe* GetSqeOrFlush()
    {
        IoUringSqe* sqe = _ring.GetSqe();
        if (sqe != null)
        {
            return sqe;
        }

        // SQ is full: flush queued SQEs to the kernel (which frees ring slots) and retry. A few
        // rounds clear the transient fullness a large CQE batch causes; only a genuinely stuck ring
        // falls through to throw.
        for (int attempt = 0; attempt < 16 && sqe == null; attempt++)
        {
            _ring.SubmitAndWait(0);
            sqe = _ring.GetSqe();
        }

        if (sqe == null)
        {
            throw new InvalidOperationException("io_uring SQ still full after repeated flush");
        }

        return sqe;
    }
}
