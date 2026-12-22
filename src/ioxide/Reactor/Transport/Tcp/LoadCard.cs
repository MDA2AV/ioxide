using System.Runtime.InteropServices;

namespace ioxide;

/// <summary>
/// How far behind one reactor is, where the others made from its <see cref="ServerConfig"/> can read it
/// (<see cref="TcpOptions.AcceptBalance"/>). Its reactor writes it once a pass; one that hands it a socket counts that on it.
/// </summary>
/// <remarks>
/// Laid out by hand: what is read and written lies in 64 bytes with 128 bytes on either side that nothing writes (the
/// object's header and method table pointer, and padding), so no other object, another reactor's card least of all,
/// shares a cache line with it, nor the line next to it, which a CPU may fetch in the same pair.
/// </remarks>
[StructLayout(LayoutKind.Explicit)]
internal sealed class LoadCard
{
    /// <summary>The backlog of a reactor that can take no connection: far more than any other's, so it is handed none.</summary>
    internal const int NoRoom = int.MaxValue / 2;

    // Where the fields start: past the header (8 bytes) and the method table pointer (8), 128 bytes into the object.
    private const int Fields = 112;

    /// <summary>The reactor this is the card of, which a socket is handed to.</summary>
    [FieldOffset(Fields)] internal readonly Reactor? Owner;

    /// <summary>
    /// The completions its last pass found ready, plus one for each millisecond the pass before that ran, plus the
    /// sockets handed to it since, less those it handed on.
    /// </summary>
    [FieldOffset(Fields + 8)] internal int Backlog;

    // The last 8 of the 128 bytes past the 64 above, so the object reaches that far.
#pragma warning disable CS0169
    [FieldOffset(Fields + 64 + 120)] private readonly long _end;
#pragma warning restore CS0169

    internal LoadCard(Reactor? owner) => Owner = owner;

    /// <summary>
    /// Whether the reactor of this card, which accepted a socket, hands it to the other's: if that one, with the socket, is
    /// at most half as far behind. The socket then counts there, and here no more.
    /// </summary>
    internal bool HandsTo(LoadCard other)
    {
        if ((Volatile.Read(ref other.Backlog) + 1L) * 2 > Volatile.Read(ref Backlog))
        {
            return false;
        }
        Interlocked.Decrement(ref Backlog);
        Interlocked.Increment(ref other.Backlog);
        return true;
    }
}
