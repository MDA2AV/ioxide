using System.Buffers;
using ioxide.utils;

// ReSharper disable SuggestVarOrType_BuiltInTypes

namespace ioxide;

/// <summary>
/// The connection as an <see cref="IBufferWriter{T}"/>: a response is written into a per-connection
/// slab. When it outgrows the slab the strategy is either Grow (realloc the buffer, TcpConnection.Write.Grow.cs)
/// or Segmented (spill into the connection's own segments, TcpConnection.Write.Segmented.cs). FlushAsync
/// (TcpConnection.Write.Flush.cs) then hands the buffered bytes to the ring.
/// </summary>
public sealed unsafe partial class TcpConnection : IBufferWriter<byte>
{
    // Current capacity of the per-connection write slab. Starts at _baseSlabSize and grows on demand
    // (GrowWriteSlab) when a response is larger than the slab; restored to _baseSlabSize on recycle.
    private int _writeSlabSize;
    private int _baseSlabSize;
    internal byte* WriteBuffer;
    internal int   WriteHead;
    internal int   WriteTail;
    internal int   WriteInFlight;

    // Write-overflow strategy, chosen once at construction. Grow (default) reallocs the primary slab;
    // Segmented chains the connection's own segments, flushed via SENDMSG (TcpConnection.Write.Segmented.cs).
    private WriteOverflowStrategy _overflow;

    // Outstanding IORING_CQE_F_NOTIF completions for in-flight zero-copy sends. The slab can't be
    // recycled until this hits zero (the kernel still owns the buffer until the notif). Always 0 for
    // plain SEND; reset on Clear().
    internal int   ZcNotifPending;

    private readonly UnmanagedMemoryManager _manager;

#region IBufferWriter<byte>

    // Where writes go once the connection has ended while its last send is still out (WritesDropped): nowhere that is sent.
    private byte[]? _discard;

    private Memory<byte> Discard(int sizeHint)
    {
        int need = Math.Max(sizeHint, 4096);
        if (_discard is null || _discard.Length < need)
        {
            _discard = new byte[need];
        }
        return _discard;
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        if (Volatile.Read(ref _flushInProgress) != 0)
        {
            if (WritesDropped)
            {
                return Discard(sizeHint);
            }
            throw new InvalidOperationException("Cannot write while flush is in progress.");
        }

        int need = sizeHint < 1 ? 1 : sizeHint;

        // Segmented mode backs GetMemory only while the primary slab still fits; spanning overflow
        // segments would need a per-segment MemoryManager. The consumers that actually overflow
        // (BuffersExtensions / stream copies) go through GetSpan, so this stays on the fast path.
        if (_overflow == WriteOverflowStrategy.Segmented && (_inOverflow || WriteTail + need > _writeSlabSize))
        {
            throw new NotSupportedException("GetMemory across segmented overflow is not supported; use GetSpan.");
        }

        if (WriteTail + need > _writeSlabSize)
        {
            GrowWriteSlab(WriteTail + need);
        }

        return _manager.Memory.Slice(WriteTail, _writeSlabSize - WriteTail);
    }

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        if (Volatile.Read(ref _flushInProgress) != 0)
        {
            if (WritesDropped)
            {
                return Discard(sizeHint).Span;
            }
            throw new InvalidOperationException("Cannot write while flush is in progress.");
        }

        return EnsureWritable(sizeHint < 1 ? 1 : sizeHint);
    }

    public void Advance(int count)
    {
        if (Volatile.Read(ref _flushInProgress) != 0)
        {
            if (WritesDropped)
            {
                return;
            }
            throw new InvalidOperationException("Cannot write while flush is in progress.");
        }

        // Never past what GetSpan or GetMemory handed out - the rest of the segment or slab - or the next flush
        // would send whatever lies beyond it.
        if (_inOverflow)
        {
            ref OvSeg seg = ref _ov![_ovCount - 1];
            if ((uint)count > (uint)(seg.Cap - seg.Used))
            {
                throw new ArgumentOutOfRangeException(nameof(count), count, $"Only {seg.Cap - seg.Used} bytes were handed out.");
            }
            seg.Used += count;
        }
        else
        {
            if ((uint)count > (uint)(_writeSlabSize - WriteTail))
            {
                if (WritesDropped)
                {
                    return;   // the scratch's, handed out while a flush was out, which has ended since
                }
                throw new ArgumentOutOfRangeException(nameof(count), count, $"Only {_writeSlabSize - WriteTail} bytes were handed out.");
            }
            WriteTail += count;
        }
    }

#endregion

    public void Write(ReadOnlySpan<byte> source)
    {
        if (Volatile.Read(ref _flushInProgress) != 0)
        {
            if (WritesDropped)
            {
                return;
            }
            throw new InvalidOperationException("Cannot write while flush is in progress.");
        }

        // Grow mode: one contiguous copy into the (possibly grown) slab.
        if (_overflow == WriteOverflowStrategy.Grow)
        {
            int len = source.Length;
            if (WriteTail + len > _writeSlabSize)
            {
                GrowWriteSlab(WriteTail + len);
            }

            source.CopyTo(new Span<byte>(WriteBuffer + WriteTail, len));
            WriteTail += len;
            return;
        }

        // Segmented mode: spill across the primary slab and the connection's own overflow segments.
        //
        // A source that would take what is staged past what a flush counts is refused before a byte of it is taken. The
        // loop alone took what fit and was refused at the next segment, so a caller who flushed and wrote the source again
        // sent those bytes twice. Only a source longer than the span it starts in can be refused, so the room (SpillRoom)
        // is looked at only then.
        if (source.Length > SpanLeft && source.Length > SpillRoom)
        {
            throw SpillRefused(source.Length);
        }

        while (source.Length > 0)
        {
            Span<byte> dst = EnsureWritable(1);
            int n = Math.Min(dst.Length, source.Length);
            source.Slice(0, n).CopyTo(dst);
            if (_inOverflow)
            {
                _ov![_ovCount - 1].Used += n;
            }
            else
            {
                WriteTail += n;
            }
            source = source.Slice(n);
        }
    }

    // Returns a writable span at the current write position. Grow: grow the contiguous slab
    // (TcpConnection.Write.Grow.cs). Segmented: stay in the primary slab until it fills, then write into
    // the connection's own overflow segments (TcpConnection.Write.Segmented.cs).
    private Span<byte> EnsureWritable(int need)
    {
        if (_overflow == WriteOverflowStrategy.Grow)
        {
            if (WriteTail + need > _writeSlabSize)
            {
                GrowWriteSlab(WriteTail + need);
            }
            return new Span<byte>(WriteBuffer + WriteTail, _writeSlabSize - WriteTail);
        }

        if (!_inOverflow)
        {
            if (WriteTail + need <= _writeSlabSize)
            {
                return new Span<byte>(WriteBuffer + WriteTail, _writeSlabSize - WriteTail);
            }
            RentOverflow(need);
        }
        else
        {
            ref OvSeg cur = ref _ov![_ovCount - 1];
            if (cur.Used + need > cur.Cap)
            {
                RentOverflow(need);
            }
        }

        ref OvSeg seg = ref _ov![_ovCount - 1];
        return new Span<byte>((byte*)seg.Ptr + seg.Used, seg.Cap - seg.Used);
    }
}
