using System.Net;
using System.Net.Sockets;
using System.Text;

namespace Ioxide.Tests;

/// <summary>A response the samples' HTTP/1.1 sent: its status, its headers by lower-case name, and its body.</summary>
internal sealed record Response(int Status, Dictionary<string, string> Headers, byte[] Body)
{
    public string Text => Encoding.ASCII.GetString(Body);
}

/// <summary>
/// HTTP/1.1 over any stream, a response at a time by its Content-Length, keeping what was read past one for the next: so
/// a test can count the answers, and see what came after the last.
/// </summary>
internal sealed class Http1(Stream stream)
{
    private byte[] _buffer = new byte[64 * 1024];
    private int _start;
    private int _end;
    private int _responses;

    public static byte[] Request(string path) => Encoding.ASCII.GetBytes($"GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n");

    public void Send(string path) => stream.Write(Request(path));

    /// <summary>The next response, read whole; null when the stream ended before its first byte.</summary>
    public Response? Read()
    {
        int headEnd;
        while ((headEnd = Buffered.IndexOf("\r\n\r\n"u8)) < 0)
        {
            if (!Fill())
            {
                return _end == _start
                    ? null
                    : throw new Exception($"the stream ended inside a response's head: \"{Encoding.ASCII.GetString(Buffered)}\"");
            }
        }

        string[] lines = Encoding.ASCII.GetString(_buffer, _start, headEnd).Split("\r\n");
        _start += headEnd + 4;
        Assert.True(lines[0].StartsWith("HTTP/1.1 ", StringComparison.Ordinal) && lines[0].Length >= 12, $"not a status line: \"{lines[0]}\"");
        int status = int.Parse(lines[0].AsSpan(9, 3));
        var headers = new Dictionary<string, string>();
        foreach (string line in lines.Skip(1))
        {
            int colon = line.IndexOf(':');
            headers[line[..colon].Trim().ToLowerInvariant()] = line[(colon + 1)..].Trim();
        }

        int length = int.Parse(headers.GetValueOrDefault("content-length", "0"));
        while (_end - _start < length)
        {
            if (!Fill())
            {
                throw new Exception($"the stream ended {_end - _start} bytes into a {length}-byte body");
            }
        }
        byte[] body = _buffer.AsSpan(_start, length).ToArray();
        _start += length;
        _responses++;
        return new Response(status, headers, body);
    }

    /// <summary>The next response, which has to be there.</summary>
    public Response Next() => Read() ?? throw new Exception("the stream ended where a response was due");

    /// <summary>The bytes left after the last response, to the end of the stream, or past <paramref name="limit"/> of them.</summary>
    public int ReadToEnd(int limit = 1 << 20)
    {
        while (_end - _start <= limit && Fill())
        {
        }
        int left = _end - _start;
        _start = _end;
        return left;
    }

    /// <summary>The next line of a stream with no lengths, an event stream's.</summary>
    public string ReadLine()
    {
        int lineEnd;
        while ((lineEnd = Buffered.IndexOf((byte)'\n')) < 0)
        {
            if (!Fill())
            {
                throw new Exception("the stream ended inside a line");
            }
        }
        string line = Encoding.ASCII.GetString(_buffer, _start, lineEnd).TrimEnd('\r');
        _start += lineEnd + 1;
        return line;
    }

    private ReadOnlySpan<byte> Buffered => _buffer.AsSpan(_start, _end - _start);

    private bool Fill()
    {
        if (_start > 0)
        {
            Buffered.CopyTo(_buffer);
            _end -= _start;
            _start = 0;
        }
        if (_end == _buffer.Length)
        {
            Array.Resize(ref _buffer, _buffer.Length * 2);
        }

        int n;
        try
        {
            n = stream.Read(_buffer, _end, _buffer.Length - _end);
        }
        catch (IOException e)
        {
            throw new IOException($"{e.Message}, {_responses} responses read, {_end - _start} bytes past them", e);
        }
        if (n <= 0)
        {
            return false;
        }
        _end += n;
        return true;
    }
}

/// <summary>Plain TCP clients for the samples, and how a connection to one ended.</summary>
internal static class Tcp
{
    public static Socket Connect(int port)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        socket.Connect(IPAddress.Loopback, port);
        socket.ReceiveTimeout = 10_000;
        return socket;
    }

    /// <summary>
    /// What <paramref name="writes"/> sends leaves in one segment (TCP_CORK holds it until the cork is lifted), so it
    /// reaches the server in one read: a request and the end of input together, as a busy server would read them.
    /// </summary>
    public static void InOneSegment(Socket socket, Action writes)
    {
        socket.SetRawSocketOption(6, 3, BitConverter.GetBytes(1));   // IPPROTO_TCP, TCP_CORK
        writes();
        socket.SetRawSocketOption(6, 3, BitConverter.GetBytes(0));
    }

    /// <summary>
    /// After the client's own FIN: the bytes the server still sent, and whether it ended with its FIN rather than a reset.
    /// </summary>
    public static (int Extra, bool Fin) End(Http1 http)
    {
        try
        {
            int extra = http.ReadToEnd();
            return (extra, true);
        }
        catch (IOException e) when (e.InnerException is SocketException { SocketErrorCode: SocketError.ConnectionReset })
        {
            return (0, false);
        }
    }
}

/// <summary>How a TLS connection to a sample ended, as the client read it.</summary>
/// <param name="Extra">What the server sent after the last answer the test read.</param>
/// <param name="CloseNotify">The server's close_notify came.</param>
/// <param name="SslError">The SSL error of the read that ended the stream: 6 at a close_notify, 5 at the FIN alone.</param>
/// <param name="Reason">An alert the server sent, by BoringSSL's name for it.</param>
/// <param name="Fin">The TCP FIN came right after the close_notify, or ended the stream itself.</param>
internal readonly record struct TlsEnd(int Extra, bool CloseNotify, int SslError, string? Reason, bool Fin)
{
    public const int SslErrorSyscall = 5;

    public static TlsEnd Of(RawTlsStream client, Http1 http)
    {
        int extra = http.ReadToEnd();
        bool fin = !client.CloseNotify || client.FinFollows(10_000);
        return new TlsEnd(extra, client.CloseNotify, client.LastError, client.ErrorReason, fin);
    }

    /// <summary>The clean end: nothing more, then the server's close_notify, then its FIN.</summary>
    public void IsClean()
    {
        Assert.True(Extra == 0, $"{Extra} bytes came after the answers");
        Assert.True(CloseNotify, $"the server ended without a close_notify (SSL error {SslError}{(Reason is null ? "" : $", {Reason}")})");
        Assert.True(Fin, "no FIN right after the server's close_notify");
    }

    /// <summary>A failed connection's end: the FIN alone, no close_notify that would tell the client the answers are whole.</summary>
    public void IsFinAlone()
    {
        Assert.True(Extra == 0, $"{Extra} bytes came after the answers");
        Assert.True(!CloseNotify, "a close_notify ended a connection that failed: it tells the client every answer is whole");
        Assert.True(SslError == SslErrorSyscall, $"not the FIN alone: SSL error {SslError}{(Reason is null ? "" : $", {Reason}")}");
    }
}
