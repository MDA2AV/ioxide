namespace ioxide.ngtcp2;

/// <summary>One reactor's part in the handshakes of an engine. Read and written on that reactor only.</summary>
internal sealed class ReactorHandshakes
{
    /// <summary>Connections this reactor accepted whose handshake is still going on.</summary>
    public int Open;

    /// <summary>The socket the reactor's connections send from, or -1 until one has finished its handshake.</summary>
    public int ServingFd = -1;
}
