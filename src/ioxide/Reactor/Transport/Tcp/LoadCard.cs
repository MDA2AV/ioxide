using System.Runtime.InteropServices;

namespace ioxide;

/// <summary>
/// What one reactor publishes for the others of its fleet (<see cref="TcpOptions.AcceptBalance"/>), and the counts they
/// read of it between its readings. Its reactor writes it, at each tick and at each connection it starts; the others read
/// it, and count on it the sockets they hand that reactor.
/// </summary>
/// <remarks>
/// Laid out by hand: what is read and written lies in 64 bytes with 128 bytes on either side that nothing writes (the
/// object's header and method table pointer, and padding), so no other object, another reactor's card least of all,
/// shares a cache line with it, nor the line next to it, which a CPU may fetch in the same pair.
/// </remarks>
[StructLayout(LayoutKind.Explicit)]
internal sealed class LoadCard
{
    // Where the fields start: past the header (8 bytes) and the method table pointer (8), 128 bytes into the object.
    private const int Fields = 112;

    /// <summary>The reactor this is the card of, which a socket is handed to. AcceptBalancer never looks at it.</summary>
    [FieldOffset(Fields)] internal readonly Reactor? Owner;

    // Its last reading, written at each tick: when, the share of the tick its thread was on a CPU (percent), the
    // connections it had then, those that ended per tick (smoothed over about a second, x256), in incremental mode the
    // group ids it had left, and on the shared ring its free buffers past MinFreeBuffersPercent (int.MaxValue, no limit,
    // in incremental mode or where the kernel can't tell).
    [FieldOffset(Fields + 8)] internal long ReadAtMs;
    [FieldOffset(Fields + 16)] internal int Load;
    [FieldOffset(Fields + 20)] internal int LiveAtRead;
    [FieldOffset(Fields + 24)] internal int EndedPerTick256;
    [FieldOffset(Fields + 28)] internal int GidsLeftAtRead;
    [FieldOffset(Fields + 32)] internal int SpareBuffersAtRead;

    // What it took since: the connections it ever started (its own and handed ones), the count at its last reading, and
    // the sockets handed to it that it has not started yet.
    [FieldOffset(Fields + 36)] internal int StartedAtRead;
    [FieldOffset(Fields + 40)] internal int Started;
    [FieldOffset(Fields + 44)] internal int Inbound;

    /// <summary>Its reactor stops, or has faulted: it is handed nothing.</summary>
    [FieldOffset(Fields + 48)] internal volatile bool Stopping;

    /// <summary>Its connections have rings of their own, which its group ids limit (ServerConfig.Incremental).</summary>
    [FieldOffset(Fields + 49)] internal readonly bool Incremental;

    // The last 8 of the 128 bytes past the 64 above, so the object reaches that far.
#pragma warning disable CS0169
    [FieldOffset(Fields + 64 + 120)] private readonly long _end;
#pragma warning restore CS0169

    internal LoadCard(Reactor? owner, bool incremental)
    {
        Owner = owner;
        Incremental = incremental;
    }

    // A connection started on its reactor, its own or one handed to it. Its reactor's thread alone writes the count.
    internal void CountStarted() => Volatile.Write(ref Started, Started + 1);
}
