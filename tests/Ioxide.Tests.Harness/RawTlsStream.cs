using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Security.Cryptography;

namespace Ioxide.Tests;

/// <summary>
/// A TLS client stream over BoringSSL on a blocking socket, which tells the server's close_notify from a bare EOF, as
/// SslStream does not: <see cref="CloseNotify"/> once a read met the alert, <see cref="BareEof"/> once the connection
/// ended without it, or with a record cut short. Certificates are not checked.
/// </summary>
public sealed unsafe class RawTlsStream : Stream
{
    private const string Ssl = "libioxide_boringssl.so";
    private const int SSL_ERROR_WANT_READ = 2, SSL_ERROR_SYSCALL = 5, SSL_ERROR_ZERO_RETURN = 6;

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
    [DllImport(Ssl)] private static extern uint ERR_peek_last_error();
    [DllImport(Ssl)] private static extern nint ERR_reason_error_string(uint packedError);
    [DllImport(Ssl)] private static extern nint BIO_s_mem();
    [DllImport(Ssl)] private static extern nint BIO_new(nint method);
    [DllImport(Ssl)] private static extern int BIO_read(nint bio, byte* data, int length);
    [DllImport(Ssl)] private static extern int BIO_write(nint bio, byte* data, int length);
    [DllImport(Ssl)] private static extern nuint BIO_ctrl_pending(nint bio);
    [DllImport(Ssl)] private static extern void SSL_set_bio(nint ssl, nint rbio, nint wbio);
    [DllImport(Ssl)] private static extern int SSL_shutdown(nint ssl);
    [DllImport(Ssl)] private static extern int SSL_key_update(nint ssl, int requestType);
    [DllImport(Ssl)] private static extern void SSL_set_msg_callback(nint ssl, delegate* unmanaged<int, int, int, byte*, nuint, nint, void*, void> callback);
    [DllImport(Ssl)] private static extern void SSL_set_msg_callback_arg(nint ssl, void* arg);
    [DllImport(Ssl)] private static extern int SSL_send_fatal_alert(nint ssl, byte alert);
    [DllImport(Ssl)] private static extern void SSL_CTX_set_keylog_callback(nint ctx, delegate* unmanaged<nint, byte*, void> callback);

    private readonly Socket _socket;
    private nint _ctx;
    private nint _ssl;

    private RawTlsStream(Socket socket, nint ctx, nint ssl)
    {
        _socket = socket;
        _ctx = ctx;
        _ssl = ssl;
        _serverKeyUpdates = (int*)NativeMemory.AllocZeroed(sizeof(int));
        SSL_set_msg_callback(ssl, &OnMessage);
        SSL_set_msg_callback_arg(ssl, _serverKeyUpdates);
    }

    private int* _serverKeyUpdates;

    /// <summary>The KeyUpdates the server has sent, among the records read so far: those that ask for none back, as an answer is to.</summary>
    public int ServerKeyUpdates => *_serverKeyUpdates;

    [UnmanagedCallersOnly]
    private static void OnMessage(int isWrite, int version, int contentType, byte* message, nuint length, nint ssl, void* serverKeyUpdates)
    {
        if (isWrite == 0 && contentType == 22 && message[0] == 24 && message[4] == 0)
        {
            ++*(int*)serverKeyUpdates;
        }
    }

    /// <summary>The server's close_notify was read.</summary>
    public bool CloseNotify { get; private set; }

    /// <summary>The connection ended without a close_notify, or in the middle of a record.</summary>
    public bool BareEof { get; private set; }

    /// <summary>The SSL error of the read that ended the stream, or 0.</summary>
    public int LastError { get; private set; }

    /// <summary>
    /// For a read that ended with <see cref="SslErrorSsl"/>, BoringSSL's reason: an alert the server sent reads as
    /// <c>SSLV3_ALERT_...</c>, a record that failed to decrypt as <c>DECRYPTION_FAILED_OR_BAD_RECORD_MAC</c>.
    /// </summary>
    public string? ErrorReason { get; private set; }

    /// <summary>The socket underneath.</summary>
    public Socket Socket => _socket;

    /// <summary>
    /// Connects to 127.0.0.1:<paramref name="port"/> and completes the handshake, offering <paramref name="alpn"/>. A
    /// <paramref name="receiveBuffer"/> other than 0 is the socket's SO_RCVBUF, set before the connect: it bounds what the
    /// client's kernel takes in while the client reads nothing.
    /// </summary>
    public static RawTlsStream Connect(int port, string? alpn = null, int receiveBuffer = 0, bool ownRecords = false)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        if (receiveBuffer > 0)
        {
            socket.ReceiveBufferSize = receiveBuffer;
        }
        socket.Connect(IPAddress.Loopback, port);
        return Over(socket, alpn, ownRecords);
    }

    /// <summary>
    /// Completes the handshake over a socket already connected, offering <paramref name="alpn"/>: for a server that has to
    /// see the connection first, as a fleet that keeps only those its first reactor accepted. The stream owns the socket.
    /// With <paramref name="ownRecords"/> the client keeps its traffic secret, for <see cref="SendRecord"/>.
    /// </summary>
    public static RawTlsStream Over(Socket socket, string? alpn = null, bool ownRecords = false)
    {
        nint ctx = SSL_CTX_new(TLS_method());
        if (ownRecords)
        {
            SSL_CTX_set_keylog_callback(ctx, &OnKeylog);
        }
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
    /// As <see cref="Connect"/>, but the client's last handshake flight, its Finished, goes out in one write with
    /// <paramref name="request"/> in a record of its own, then <paramref name="after"/>, as a client's first records
    /// pipelined with it do; less the last <paramref name="holdBack"/> bytes, which <see cref="SendHeld"/> sends. With
    /// <paramref name="askForKeys"/>, a KeyUpdate that asks for the server's goes ahead of the request. Reads go over the
    /// socket from then on.
    /// </summary>
    public static RawTlsStream ConnectWithFinished(int port, ReadOnlySpan<byte> after, ReadOnlySpan<byte> request = default,
        string? alpn = null, int holdBack = 0, bool askForKeys = false)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        socket.Connect(IPAddress.Loopback, port);
        nint ctx = SSL_CTX_new(TLS_method());
        nint ssl = SSL_new(ctx);
        var stream = new RawTlsStream(socket, ctx, ssl);
        try
        {
            nint rbio = BIO_new(BIO_s_mem());
            nint wbio = BIO_new(BIO_s_mem());
            SSL_set_bio(ssl, rbio, wbio);   // ssl owns both BIOs now
            if (alpn is not null)
            {
                byte[] protos = [(byte)alpn.Length, .. System.Text.Encoding.ASCII.GetBytes(alpn)];
                fixed (byte* p = protos)
                {
                    SSL_set_alpn_protos(ssl, p, (uint)protos.Length);
                }
            }

            byte[] buffer = new byte[16 * 1024];
            ERR_clear_error();
            while (true)
            {
                int ret = SSL_connect(ssl);
                if (ret == 1)
                {
                    break;
                }
                int error = SSL_get_error(ssl, ret);
                if (error != SSL_ERROR_WANT_READ)
                {
                    throw new IOException($"TLS handshake failed (SSL error {error})");
                }

                SendPending(socket, wbio, default);
                int n = socket.Receive(buffer);
                if (n <= 0)
                {
                    throw new IOException("the server closed during the handshake");
                }
                fixed (byte* p = buffer)
                {
                    BIO_write(rbio, p, n);
                }
            }

            if (BIO_ctrl_pending(rbio) != 0)
            {
                throw new IOException("the server sent more than its handshake ahead of the client's Finished");
            }
            if (askForKeys)
            {
                stream.KeyUpdate(requested: true);
            }
            fixed (byte* p = request)
            {
                if (!request.IsEmpty && SSL_write(ssl, p, request.Length) != request.Length)
                {
                    throw new IOException("the request could not be sealed behind the Finished");
                }
            }
            stream._held = SendPending(socket, wbio, after, holdBack);
            if (SSL_set_fd(ssl, (int)socket.Handle) != 1)   // frees the memory BIOs
            {
                throw new IOException("SSL_set_fd failed");
            }
            return stream;
        }
        catch
        {
            stream.Dispose();
            throw;
        }
    }

    // What the client's BIO holds, then extra, in one write, less the last holdBack bytes, which it hands back.
    private static byte[] SendPending(Socket socket, nint wbio, ReadOnlySpan<byte> extra, int holdBack = 0)
    {
        int pending = (int)BIO_ctrl_pending(wbio);
        byte[] bytes = new byte[pending + extra.Length];
        fixed (byte* p = bytes)
        {
            if (pending > 0 && BIO_read(wbio, p, pending) != pending)
            {
                throw new IOException("the client's handshake bytes could not be read back");
            }
        }
        extra.CopyTo(bytes.AsSpan(pending));
        socket.Send(bytes.AsSpan(0, bytes.Length - holdBack));
        return bytes[^holdBack..];
    }

    private byte[] _held = [];

    /// <summary>Sends what <see cref="ConnectWithFinished"/> held back.</summary>
    public void SendHeld() => _socket.Send(_held);

    // The client's application traffic secrets, by SSL, for the streams that make their own records.
    private static readonly ConcurrentDictionary<nint, byte[]> ClientSecrets = new();
    private ulong _sequence;

    [UnmanagedCallersOnly]
    private static void OnKeylog(nint ssl, byte* line)
    {
        string[] parts = Marshal.PtrToStringAnsi((nint)line)!.Split(' ');
        if (parts is ["CLIENT_TRAFFIC_SECRET_0", _, var secret])
        {
            ClientSecrets[ssl] = Convert.FromHexString(secret);
        }
    }

    /// <summary>
    /// Sends one TLS 1.3 record of the client's own making, of any type and content, under its application traffic key:
    /// for what BoringSSL won't send, such as an alert after the close_notify. TLS_AES_128_GCM_SHA256 only, which a kTLS
    /// server pins, on a stream connected with ownRecords whose records since the handshake were all sent this way.
    /// </summary>
    public void SendRecord(byte type, ReadOnlySpan<byte> content)
    {
        byte[] secret = ClientSecrets[_ssl];
        byte[] key = ExpandLabel(secret, "key", 16);
        byte[] nonce = ExpandLabel(secret, "iv", 12);
        for (int i = 0; i < 8; i++)
        {
            nonce[4 + i] ^= (byte)(_sequence >> ((7 - i) * 8));
        }
        _sequence++;

        byte[] inner = [.. content, type];
        byte[] record = new byte[5 + inner.Length + 16];
        record[0] = 23;   // application_data, as every TLS 1.3 record is on the wire
        record[1] = 3;
        record[2] = 3;
        BinaryPrimitives.WriteUInt16BigEndian(record.AsSpan(3), (ushort)(inner.Length + 16));
        using var gcm = new AesGcm(key, 16);
        gcm.Encrypt(nonce, inner, record.AsSpan(5, inner.Length), record.AsSpan(5 + inner.Length), record.AsSpan(0, 5));
        _socket.Send(record);
    }

    // HKDF-Expand-Label (RFC 8446 7.1) with an empty context.
    private static byte[] ExpandLabel(byte[] secret, string label, int length)
    {
        byte[] name = System.Text.Encoding.ASCII.GetBytes("tls13 " + label);
        byte[] info = [(byte)(length >> 8), (byte)length, (byte)name.Length, .. name, 0];
        return HKDF.Expand(HashAlgorithmName.SHA256, secret, length, info);
    }

    /// <summary>Sends the client's close_notify and goes on reading: a TLS half-close, the socket left open.</summary>
    public void SendCloseNotify()
    {
        ERR_clear_error();
        int ret = SSL_shutdown(_ssl);
        if (ret < 0)
        {
            throw new IOException($"SSL_shutdown failed (SSL error {SSL_get_error(_ssl, ret)})");
        }
    }

    /// <summary>
    /// Queues a TLS 1.3 KeyUpdate, which asks the server for one back when <paramref name="requested"/>. It goes out ahead of
    /// the next write.
    /// </summary>
    public void KeyUpdate(bool requested = false)
    {
        if (SSL_key_update(_ssl, requested ? 1 : 0) != 1)   // SSL_KEY_UPDATE_REQUESTED, _NOT_REQUESTED
        {
            throw new IOException("SSL_key_update failed");
        }
    }

    /// <summary>Sends a fatal alert, as a client that gives up does; the socket is left open.</summary>
    public void SendFatalAlert(byte description)
    {
        ERR_clear_error();
        int ret = SSL_send_fatal_alert(_ssl, description);
        if (ret != 1)
        {
            throw new IOException($"SSL_send_fatal_alert failed (SSL error {SSL_get_error(_ssl, ret)})");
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

        if (error == SslErrorSsl && ERR_peek_last_error() is var packed and not 0)
        {
            ErrorReason = Marshal.PtrToStringAnsi(ERR_reason_error_string(packed));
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
            ClientSecrets.TryRemove(_ssl, out _);
            SSL_free(_ssl);
            _ssl = 0;
            NativeMemory.Free(_serverKeyUpdates);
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
