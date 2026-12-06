using System.IO.Pipelines;

namespace ioxide;

/// <summary>
/// A duplex pipe served by a reactor, which says by which: <see cref="RingHost"/>, the host that serves it, follows its
/// connection from reactor to reactor (<see cref="TcpOptions.Rebalance"/>). A protocol stack over the pipe is served there,
/// as ioxide.http2's is, without knowing what the pipe is over. ioxide's own pipes implement it, and a pipe wrapped around
/// one of them that passes it through is served the same way.
/// </summary>
public interface IRingHostedPipe : IDuplexPipe
{
    /// <summary>The host that serves the pipe: its connection's <see cref="TcpConnection.RingHost"/>.</summary>
    IRingHost RingHost { get; }
}
