using System.Runtime.InteropServices;
using ioxide.utils;
// ReSharper disable SuggestVarOrType_BuiltInTypes

namespace ioxide;

/// <summary>
/// Incremental-mode per-connection buffer-ring state. The reactor drives setup/teardown and the
/// refcounted recycle; allocations persist across pool reuse and are freed in Dispose().
/// </summary>
public sealed unsafe partial class TcpConnection
{
    internal byte*   BufRing;          // kernel-shared ring control area
    internal byte*   BufSlab;
    internal ushort  Bgid;
    internal uint    BufRingMask;
    internal bool    IncrementalMode;

    internal int[]?  CumOffset;        // per-bid: offset where the next slice begins
    internal int[]?  RefCount;         // per-bid: outstanding handler refs
    internal bool[]? KernelDone;       // per-bid: kernel finished appending

    internal int Generation => Volatile.Read(ref _generation);

    /// <summary>Hand a consumed recv buffer back, routed by the reactor's mode.</summary>
    /// <remarks>
    /// Hand every buffer back before the handler ends. One handed back after its connection's life is dropped, but in
    /// incremental mode it is told from a later life only by a 16-bit tag: one that comes back 65,536 connections later
    /// can count for the connection in its slot then, and release a buffer that connection still reads (#668).
    /// </remarks>
    public void ReturnBuffer(in SpscRecvRing.Item item)
    {
        // The buffer is this reactor's, which drops it if its tag (Gen) is another life's. By the reactor's mode, as the
        // connection's own is cleared between lives: one handed back then would go to a shared ring an incremental reactor
        // doesn't have, rather than to the tag check that drops it.
        if (_reactor.Incremental)
        {
            _reactor.EnqueueReturnQIncremental(Slot, item.Gen, item.Bid);
        }
        else
        {
            _reactor.EnqueueReturnQ(item.Bid);
        }
    }

    private void DisposeIncremental()
    {
        if (BufRing != null)
        {
            NativeMemory.AlignedFree(BufRing);
            BufRing = null;
        }
        if (BufSlab != null)
        {
            NativeMemory.AlignedFree(BufSlab);
            BufSlab = null;
        }
    }
}
