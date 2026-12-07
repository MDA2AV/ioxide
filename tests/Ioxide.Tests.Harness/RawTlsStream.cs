using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;

namespace Ioxide.Tests;

/// <summary>
/// A TLS client stream over BoringSSL on a blocking socket, which tells the server's close_notify from a bare EOF, as
/// SslStream does not: <see cref="CloseNotify"/> once a read met the alert, <see cref="BareEof"/> once the connection
/// ended without it, or with a record cut short. Certificates are not checked.
/// </summary>
public sealed unsafe class RawTlsStream : Stream
{
    private const string Ssl = "libioxide_boringssl.so";
    private const int SSL_ERROR_SYSCALL = 5, SSL_ERROR_ZERO_RETURN = 6;

    /// <summary>SSL_ERROR_SSL: a record that failed to decrypt or parse, or another protocol error.</summary>
    public const int SslErrorSsl = 1;

    [DllImport(Ssl)] private static extern nint TLS_method();
    [DllImport(Ssl)] private static extern nint SSL_CTX_new(nint method);
    [DllImport(Ssl)] private static extern void SSL_CTX_free(nint ctx);
    [DllImport(Ssl)] private static extern nint SSL_new(nint ctx);
    [DllImport(Ssl)] private static extern void SSL_free(nint ssl);
    [DllImport(Ssl)] private static extern int SSL_set_fd(nint ssl, int fd);
    [DllImport(Ssl)] private static extern int SSL_set_alpn_protos(nint ssl, byte* protos, uint length);
    [DllImport(Ssl)] private static extern int SSL_connect(nint ssl);
    [DllImport(Ssl)] private static extern int SSL_read(nint ssl, byte* buffer, int length);
    [DllImport(Ssl)] private static extern int SSL_write(nint ssl, byte* buffer, int length);
    [DllImport(Ssl)] private static extern int SSL_get_error(nint ssl, int ret);
    [DllImport(Ssl)] private static extern void ERR_clear_error();

    private readonly Socket _socket;
    private nint _ctx;
    private nint _ssl;

    private RawTlsStream(Socket socket, nint ctx, nint ssl)
    {
        _socket = socket;
        _ctx = ctx;
        _ssl = ssl;
    }

    /// <summary>The server's close_notify was read.</summary>
    public bool CloseNotify { get; private set; }

    /// <summary>The connection ended without a close_notify, or in the middle of a record.</summary>
    public bool BareEof { get; private set; }

    /// <summary>The SSL error of the read that ended the stream, or 0.</summary>
    public int LastError { get; private set; }

    /// <summary>The socket underneath.</summary>
    public Socket Socket => _socket;

    /// <summary>
    /// Connects to 127.0.0.1:<paramref name="port"/> and completes the handshake, offering <paramref name="alpn"/>. A
    /// <paramref name="receiveBuffer"/> other than 0 is the socket's SO_RCVBUF, set before the connect: it bounds what the
    /// client's kernel takes in while the client reads nothing.
    /// </summary>
    public static RawTlsStream Connect(int port, string? alpn = null, int receiveBuffer = 0)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        if (receiveBuffer > 0)
        {
            socket.ReceiveBufferSize = receiveBuffer;
        }
        socket.Connect(IPAddress.Loopback, port);
        return Over(socket, alpn);
    }

    /// <summary>
    /// Completes the handshake over a socket already connected, offering <paramref name="alpn"/>: for a server that has to
    /// see the connection first, as a fleet that keeps only those its first reactor accepted. The stream owns the socket.
    /// </summary>
    public static RawTlsStream Over(Socket socket, string? alpn = null)
    {
        nint ctx = SSL_CTX_new(TLS_method());
        nint ssl = SSL_new(ctx);
        var stream = new RawTlsStream(socket, ctx, ssl);
        try
        {
            if (SSL_set_fd(ssl, (int)socket.Handle) != 1)
            {
                throw new IOException("SSL_set_fd failed");
            }

            if (alpn is not null)
            {
                byte[] protos = [(byte)alpn.Length, .. System.Text.Encoding.ASCII.GetBytes(alpn)];
                fixed (byte* p = protos)
                {
                    SSL_set_alpn_protos(ssl, p, (uint)protos.Length);
                }
            }

            ERR_clear_error();
            int ret = SSL_connect(ssl);
            if (ret != 1)
            {
                throw new IOException($"TLS handshake failed (SSL error {SSL_get_error(ssl, ret)})");
            }

            return stream;
        }
        catch
        {
            stream.Dispose();
            throw;
        }
    }

    /// <summary>
    /// After the close_notify, whether the TCP FIN follows within <paramref name="timeoutMs"/>, with nothing in between.
    /// </summary>
    public bool FinFollows(int timeoutMs)
    {
        _socket.ReceiveTimeout = timeoutMs;
        try
        {
            return _socket.Receive(new byte[16]) == 0;
        }
        catch (SocketException)
        {
            return false;   // a timeout, or a reset rather than a FIN
        }
    }

    public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

    public override int Read(Span<byte> buffer)
    {
        if (CloseNotify || BareEof || buffer.Length == 0)
        {
            return 0;
        }

        ERR_clear_error();
        int n;
        fixed (byte* p = buffer)
        {
            n = SSL_read(_ssl, p, buffer.Length);
        }
        if (n > 0)
        {
            return n;
        }

        int error = SSL_get_error(_ssl, n);
        LastError = error;
        if (error == SSL_ERROR_ZERO_RETURN)
        {
            CloseNotify = true;
            return 0;
        }

        // The socket's end with no alert, or with a record cut short (BoringSSL's SSL_R_UNEXPECTED_EOF), or a reset.
        BareEof = true;
        if (error != SSL_ERROR_SYSCALL && error != 1)
        {
            throw new IOException($"SSL_read failed (SSL error {error})");
        }
        return 0;
    }

    public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

    public override void Write(ReadOnlySpan<byte> buffer)
    {
        while (!buffer.IsEmpty)
        {
            ERR_clear_error();
            int n;
            fixed (byte* p = buffer)
            {
                n = SSL_write(_ssl, p, buffer.Length);
            }
            if (n <= 0)
            {
                throw new IOException($"SSL_write failed (SSL error {SSL_get_error(_ssl, n)})");
            }
            buffer = buffer[n..];
        }
    }

    public override void Flush()
    {
    }

    protected override void Dispose(bool disposing)
    {
        if (_ssl != 0)
        {
            SSL_free(_ssl);
            _ssl = 0;
        }
        if (_ctx != 0)
        {
            SSL_CTX_free(_ctx);
            _ctx = 0;
        }
        _socket.Dispose();
        base.Dispose(disposing);
    }

    public override bool CanRead => true;
    public override bool CanSeek => false;
    public override bool CanWrite => true;
    public override long Length => throw new NotSupportedException();
    public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
}
