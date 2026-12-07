namespace ioxide;

public readonly struct RecvSnapshot
{
    public readonly long Tail;

    /// <summary>
    /// Nothing more will be read: the connection has closed, or, under kTLS receive, the client's close_notify ended its
    /// input. Then <see cref="TcpConnection.IsClosed"/> stays false, and the handler can still answer.
    /// </summary>
    public readonly bool IsClosed;

    public RecvSnapshot(long tail, bool isClosed)
    {
        Tail = tail;
        IsClosed = isClosed;
    }

    public static RecvSnapshot Closed() => new(0, isClosed: true);
}
