using System.IO.Pipelines;

namespace ioxide;

public sealed class TcpConnectionDualPipe : IRingHostedPipe
{
    private readonly TcpConnectionPipeReader _input;
    private readonly Reactor _reactor;

    public PipeReader Input => _input;
    public PipeWriter Output { get; }

    /// <summary>The host that serves the pipe: the connection's <see cref="TcpConnection.Reactor"/>.</summary>
    public IRingHost RingHost => _reactor;

    public TcpConnectionDualPipe(TcpConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        _reactor = connection.Reactor;
        _input = new TcpConnectionPipeReader(connection);
        Output = new TcpConnectionPipeWriter(connection);
    }

    /// <summary>
    /// Whether the connection is still in the life this pipe was made for. Connections are pooled: once this is
    /// false, the connection has ended and may already be serving another client.
    /// </summary>
    public bool IsValid() => _input.IsValid();
}
