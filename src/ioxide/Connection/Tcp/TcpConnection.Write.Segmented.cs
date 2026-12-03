using System.Runtime.InteropServices;
using static ioxide.Native;

// ReSharper disable SuggestVarOrType_BuiltInTypes

namespace ioxide;

/// <summary>
/// Segmented write overflow (<see cref="WriteOverflowStrategy.Segmented"/>). When a response outgrows
/// the primary write slab (see TcpConnection.Write.cs) the extra bytes spill into segments chained here,
/// each twice the last, then flushed with vectored SENDMSG instead of growing one contiguous buffer: one
/// SENDMSG, or one per UIO_MAXIOV iovecs for a response spilled into more segments than that.
/// </summary>
public sealed unsafe partial class TcpConnection
{
    // Once the primary slab (WriteBuffer/WriteTail) fills, further bytes spill into these segments. All empty
    // on the fast path / in Grow mode.
    private struct OvSeg { public nint Ptr; public int Used; public int Cap; }
    private OvSeg[]? _ov;
    private int  _ovCount;
    private bool _inOverflow;
    private bool _flushVectored;       // pending flush spans segments -> SENDMSG instead of a plain SEND

    // Segments stay in _ov after their response, for this connection's next one, until recycle. Per connection,
    // not per reactor: the flush orders their rent and return, which a pool shared between connections lacked (#402).
    private int _ovKept;

    // The bytes in every chained segment but the last, the one being written to: with WriteTail and the last's Used,
    // all that is staged for the next flush, which RentOverflow keeps within what a flush counts.
    private int _ovSealed;

    // What is staged for one flush is int.MaxValue bytes at most, the most a flush counts (WriteInFlight): past it the
    // count wrapped, and the flush sent part of what was staged, or none of it, as if that were all. This is the room left
    // under that. RentOverflow cuts every segment to it, so it is exactly what can still be written before the flush.
    private long SpillRoom => int.MaxValue - (WriteTail + (long)_ovSealed + (_ovCount > 0 ? _ov![_ovCount - 1].Used : 0));

    // What the span the next write starts in still holds: the rest of the slab, or of the last segment. Never more than
    // SpillRoom.
    private int SpanLeft => _inOverflow ? _ov![_ovCount - 1].Cap - _ov[_ovCount - 1].Used : _writeSlabSize - WriteTail;

    // A write past SpillRoom, refused before anything is taken from it or handed out for it, as Grow refuses past its cap.
    private static OutOfMemoryException SpillRefused(int need)
        => new($"One flush sends {int.MaxValue} bytes at most, and {need} more would pass that; flush before writing more.");

    // Stable scatter-gather descriptors for SENDMSG; the kernel reads them until the send completes.
    private iovec*  _iov;
    private msghdr* _msg;
    private int     _iovCap;
    private int     _sendIovIndex;     // first iovec not yet fully sent (partial-send re-slice)

    internal msghdr* MsgHdr => _msg;
    internal bool FlushVectored => _flushVectored;

    // Chains the next segment, big enough for `need`: the one kept at this position if it is, else a new one
    // twice the size of the last (from twice the slab, up to 64 slabs), so a response that spills a lot
    // spills into few segments.
    //
    // No bigger than the room left for the flush (SpillRoom), and a write that needs more is refused here.
    private void RentOverflow(int need)
    {
        long room = SpillRoom;
        if (need > room)
        {
            throw SpillRefused(need);
        }

        _ov ??= new OvSeg[8];
        int k = _ovCount;
        if (k == _ov.Length)
        {
            Array.Resize(ref _ov, _ov.Length * 2);
        }

        if (k >= _ovKept || _ov[k].Cap < need || _ov[k].Cap > room)
        {
            int cap = (int)Math.Min(Math.Max((long)_baseSlabSize << Math.Min(k + 1, 6), need), room);

            // Allocated before the kept segment it replaces is freed, so an allocation that throws leaves that
            // one as it was. Freed first, _ov[k] kept the freed block and its size, for the next spill to write
            // into and the recycle to free a second time.
            nint ptr = (nint)NativeMemory.AlignedAlloc((nuint)cap, 64);
            if (k < _ovKept)
            {
                NativeMemory.AlignedFree((void*)_ov[k].Ptr);   // kept, but too small for this write or bigger than its room
            }

            _ov[k] = new OvSeg { Ptr = ptr, Used = 0, Cap = cap };
            _ovKept = Math.Max(_ovKept, k + 1);
        }

        if (k > 0)
        {
            _ovSealed += _ov[k - 1].Used;   // written to no more: only the last segment is
        }
        _ovCount = k + 1;
        _inOverflow = true;
    }

    // Gives back the last segment while nothing has been written to it: one a file read spilled into and then
    // committed nothing to. Left in the chain, it kept the response spilled, and GetMemory refused until the
    // next flush, for no bytes at all. It stays kept for the next spill, like a released one.
    private void ReturnEmptySpill()
    {
        if (_ovCount > 0 && _ov![_ovCount - 1].Used == 0)
        {
            _ovCount--;
            _inOverflow = _ovCount > 0;
            if (_inOverflow)
            {
                _ovSealed -= _ov[_ovCount - 1].Used;   // the last again, so written to again
            }
        }
    }

    // Builds the stable iovec/msghdr describing [primary, overflow...] for a SENDMSG. Lazily allocates
    // and grows the iovec storage; the msghdr is allocated once and reused.
    //
    // The msghdr names UIO_MAXIOV entries at most: the kernel refused one with more whole, so a response spilled into
    // 1,024 segments or more sent nothing and lost its connection. The SENDMSG's completion then finds the flush not
    // done and sends on from where it stopped (AdvanceIov), as it does after a short send.
    private void BuildIovec()
    {
        int n = 1 + _ovCount;
        if (_iovCap < n)
        {
            // Allocated before the old one is freed: a throw here leaves the old one where it was, not a pointer freed twice.
            // Sized in nuint: as an int product it wrapped from 2^27 entries.
            var grown = (iovec*)NativeMemory.AlignedAlloc((nuint)sizeof(iovec) * (nuint)n, 16);
            if (_iov != null) NativeMemory.AlignedFree(_iov);
            _iov = grown;
            _iovCap = n;
        }
        if (_msg == null)
        {
            _msg = (msghdr*)NativeMemory.AlignedAlloc((nuint)sizeof(msghdr), 16);
            NativeMemory.Clear(_msg, (nuint)sizeof(msghdr));
        }

        _iov[0].iov_base = WriteBuffer;
        _iov[0].iov_len  = (nuint)WriteTail;
        for (int i = 0; i < _ovCount; i++)
        {
            _iov[i + 1].iov_base = (void*)_ov![i].Ptr;
            _iov[i + 1].iov_len  = (nuint)_ov[i].Used;
        }

        _sendIovIndex = 0;
        NameNext(n);
    }

    // Points the msghdr at the next entries to send, from _sendIovIndex: UIO_MAXIOV at most, the first of them one that
    // holds a byte. An empty entry is a span asked for and never written to, and a SENDMSG that named only those sent
    // nothing, which reads as a failed send: 1,024 of them in a row ended the flush with the connection closed and the
    // rest unsent. One holds a byte while the flush isn't done, so the walk stops before n.
    private void NameNext(int n)
    {
        while (_sendIovIndex < n && _iov[_sendIovIndex].iov_len == 0)
        {
            _sendIovIndex++;
        }
        _msg->msg_iov    = _iov + _sendIovIndex;
        _msg->msg_iovlen = (nuint)Math.Min(n - _sendIovIndex, UIO_MAXIOV);
    }

    // Advances the iovec past `sent` bytes after a SENDMSG that sent part of the flush - a short send, or all of the
    // UIO_MAXIOV entries it named of more - so a resubmit covers the remainder, again UIO_MAXIOV entries at most.
    internal void AdvanceIov(int sent)
    {
        int n = 1 + _ovCount;
        while (sent > 0 && _sendIovIndex < n)
        {
            int len = (int)_iov[_sendIovIndex].iov_len;
            if (sent >= len)
            {
                sent -= len;
                _sendIovIndex++;
            }
            else
            {
                _iov[_sendIovIndex].iov_base = (byte*)_iov[_sendIovIndex].iov_base + sent;
                _iov[_sendIovIndex].iov_len  = (nuint)(len - sent);
                sent = 0;
            }
        }
        NameNext(n);
    }

    // Keeps the segments for the next response and clears the overflow state.
    private void ReleaseOverflow()
    {
        for (int i = 0; i < _ovCount; i++)
        {
            _ov![i].Used = 0;
        }
        _ovCount = 0;
        _ovSealed = 0;
        _inOverflow = false;
        _flushVectored = false;
    }

    private void FreeKeptSegments()
    {
        for (int i = 0; i < _ovKept; i++)
        {
            NativeMemory.AlignedFree((void*)_ov![i].Ptr);
            _ov[i] = default;
        }
        _ovKept = 0;
    }
}
