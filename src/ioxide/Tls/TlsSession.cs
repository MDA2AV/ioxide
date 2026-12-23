using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;

namespace ioxide.tls;

/// <summary>
/// The per-connection TLS state once the handshake is done: BoringSSL decrypts inbound records and
/// encrypts outbound ones, except for whichever direction was handed to the kernel (opt-in, see
/// <see cref="TlsOptions.KernelTx"/>). One session per connection, reactor-thread only.
/// </summary>
public sealed unsafe class TlsSession : IDisposable
{
    // Defensive cap on plaintext produced by a single Decrypt. In normal operation this is bounded
    // by the ciphertext slice fed per call (one recv buffer) - decryption never expands - so the cap
    // is a guard against a pathological stream, not the everyday bound.
    private const int MaxPlaintextBytes = 8 * 1024 * 1024;

    private readonly nint _ssl;
    private readonly nint _rbio;
    private readonly nint _wbio;
    private byte[] _plain = new byte[16 * 1024];
    private int _plainLen;
    private bool _disposed;

    private GCHandle _handle;   // roots this session so the keylog callback can reach it via SSL ex_data
    private readonly TcpConnection _conn;

    /// <summary>The captured TLS 1.3 server traffic secret (set by the keylog callback during the handshake).</summary>
    internal byte[]? ServerSecret;

    /// <summary>The client traffic secret - the RX half, needed only when kTLS decrypts inbound.</summary>
    internal byte[]? ClientSecret;

    /// <summary>
    /// True once the kernel decrypts inbound records for this connection. Reads then arrive as
    /// plaintext and <see cref="Decrypt"/> has nothing left to do.
    /// </summary>
    public bool KernelRx { get; private set; }

    /// <summary>
    /// True when the kernel encrypts this connection's outbound records. <see cref="TlsOptions.KernelTx"/> asks for
    /// that and the end of the handshake decides it: a client whose FIN came in with its Finished is served by
    /// BoringSSL. <see cref="Write"/> and <see cref="TlsConnectionDualPipe"/> are correct either way.
    /// </summary>
    /// <remarks>
    /// This, not the option, is what a handler that writes plaintext to the connection itself - <c>Write</c>,
    /// <c>GetSpan</c>, <c>ReadFileAsync</c>, a <see cref="TcpConnectionPipeWriter"/> - has to go by. Where it is false
    /// those calls put cleartext on the wire: that is the raw API's risk, which the session and the dual pipe take off
    /// the handler's hands.
    /// </remarks>
    public bool KernelTx { get; private set; }

    internal void MarkKernelRx()
    {
        KernelRx = true;
        _conn.KernelRx = true;   // the reactor reads what its recv stops at
    }

    /// <summary>True once the peer sent close_notify.</summary>
    /// <remarks>
    /// Under kTLS RX the kernel holds the peer's alerts: a plain recv stops at one with EIO, and the reactor reads it then.
    /// A close_notify ends the connection's input there.
    /// </remarks>
    public bool Closed
    {
        // The BoringSSL reader asks per recv, so this stays two field reads there.
        get => _closed || (KernelRx && _conn.InputEnded && IsCurrentLife);
        private set => _closed = value;
    }

    private bool _closed;
    private readonly int _generation;   // the connection's life this session belongs to

    internal bool IsCurrentLife => _conn.Generation == _generation;

    /// <summary>
    /// The protocol ALPN settled on, or null when the client offered none this port serves. This
    /// is how a handler serving several protocols on one port knows which loop to run - without
    /// it, advertising both h2 and http/1.1 tells the client something the server cannot act on.
    /// </summary>
    public string? NegotiatedAlpn { get; private set; }

    internal void CaptureAlpn()
    {
        byte* data;
        uint length;
        BoringSsl.SSL_get0_alpn_selected(_ssl, &data, &length);
        NegotiatedAlpn = data == null || length == 0
            ? null
            : System.Text.Encoding.ASCII.GetString(data, (int)length);
    }

    /// <summary>
    /// Subject of the client certificate this peer presented, rendered for people: logs, audit
    /// trails, error messages. Null when the peer presented none - which is possible whenever
    /// <see cref="TlsOptions.ClientCaPath"/> is set but
    /// <see cref="TlsOptions.RequireClientCertificate"/> is not.
    ///
    /// A value here means the chain VALIDATED: an invalid one fails the handshake, so a connection
    /// that reached a handler never carries a certificate that was merely offered. Null means
    /// unauthenticated, and is the whole decision a handler serving a mixed port has to make.
    /// </summary>
    /// <remarks>
    /// Do not authorize on a substring of this. The format escapes a literal '/' in an attribute
    /// as "\/", which still contains '/', so a client whose organisation is
    /// <c>Acme\/CN=admin.internal</c> renders as
    /// <c>/O=Acme\/CN=admin.internal/CN=whoever.example</c> and satisfies a
    /// <c>Contains("/CN=admin.internal")</c> check while being an entirely different principal.
    /// <see cref="PeerCommonName"/> is the value to compare instead.
    /// </remarks>
    public string? PeerSubject { get; private set; }

    /// <summary>
    /// The common name of the validated client certificate, taken from the DN structurally rather
    /// than parsed back out of <see cref="PeerSubject"/>, so no escaping convention sits between
    /// the certificate and the comparison. This is the value to authorize on - compare it whole,
    /// with <see cref="StringComparison.Ordinal"/>.
    ///
    /// Null when there was no validated certificate, when the subject carries no CN (legitimate:
    /// modern certificates identify by subjectAltName), or when the CN is not usable as an
    /// identity - see the remarks.
    /// </summary>
    /// <remarks>
    /// A CN containing an embedded NUL is refused rather than truncated at it. The attack is old
    /// and specific: a certificate for <c>admin.example\0.attacker.test</c> that a lax CA issues
    /// because it only reads the tail, which then compares equal to <c>admin.example</c> in any
    /// consumer that stops at the NUL.
    /// </remarks>
    public string? PeerCommonName { get; private set; }

    internal void CapturePeerCertificate()
    {
        PeerSubject = null;
        PeerCommonName = null;
        PeerCertificateDer = null;

        // Borrowed, not owned - get0 takes no reference, so there is nothing to free.
        nint cert = BoringSsl.PeerCertificate(_ssl);
        if (cert == 0)
        {
            return;
        }

        // Belt and braces: with SSL_VERIFY_PEER and no callback BoringSSL has already failed the
        // handshake on a bad chain, so this cannot report a name that was not verified.
        if (BoringSsl.SSL_get_verify_result(_ssl) != BoringSsl.X509_V_OK)
        {
            return;
        }

        nint name = BoringSsl.X509_get_subject_name(cert);
        if (name == 0)
        {
            return;
        }

        PeerSubject = RenderSubject(name);
        PeerCommonName = ExtractCommonName(name);
        PeerCertificateDer = ExportDer(cert);
    }

    /// <summary>
    /// The verified peer certificate in DER, or null when the peer presented none. Only populated
    /// for a certificate that passed verification, on the same terms as <see cref="PeerSubject"/>.
    /// </summary>
    /// <remarks>
    /// Exists because a name is not always enough: hosts that authorize on a SAN, a fingerprint or
    /// a serial need the certificate itself, and an ASP.NET application on this transport needs one
    /// to satisfy ITlsConnectionFeature.ClientCertificate at all. Captured only when a peer
    /// certificate is present, so a server not doing mutual TLS pays nothing.
    /// </remarks>
    public byte[]? PeerCertificateDer { get; private set; }

    private static unsafe byte[]? ExportDer(nint cert)
    {
        byte* der = null;
        int length = BoringSsl.i2d_X509(cert, &der);
        if (length <= 0 || der is null)
        {
            BoringSsl.ERR_clear_error();
            return null;
        }

        try
        {
            return new ReadOnlySpan<byte>(der, length).ToArray();
        }
        finally
        {
            BoringSsl.OPENSSL_free((nint)der);   // i2d_X509 allocates when handed a null target
        }
    }

    /// <summary>
    /// The protocol version this handshake settled on, as BoringSSL's wire value (0x0303 = TLS 1.2,
    /// 0x0304 = TLS 1.3), or 0 before the handshake completes.
    /// </summary>
    public int NegotiatedProtocolVersion
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return BoringSsl.SSL_version(_ssl);
        }
    }

    /// <summary>
    /// The negotiated ciphersuite's IANA id, or 0 if there is none yet. The numbering is the same
    /// one <c>TlsCipherSuite</c> uses, so callers that must report it need no table.
    /// </summary>
    public ushort NegotiatedCipherSuiteId
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            nint cipher = BoringSsl.SSL_get_current_cipher(_ssl);
            return cipher == 0 ? (ushort)0 : (ushort)BoringSsl.SSL_CIPHER_get_protocol_id(cipher);
        }
    }

    /// <summary>
    /// Renders the DN at whatever length it actually is. The buffer-taking form of
    /// X509_NAME_oneline cannot be used for an identity: handed a buffer too small it still
    /// reports success, and writes as many whole attributes as fit. A subject longer than the
    /// buffer therefore comes back as a valid-looking prefix WITH THE CN MISSING, and two clients
    /// that agree on their leading attributes and differ later render identically - one string for
    /// two principals, which is the one thing an identity must never do.
    /// </summary>
    private static string? RenderSubject(nint name)
    {
        nint rendered = BoringSsl.X509_NAME_oneline(name, null, 0);
        if (rendered == 0)
        {
            return null;
        }

        try
        {
            return Marshal.PtrToStringUTF8(rendered);
        }
        finally
        {
            BoringSsl.OPENSSL_free(rendered);
        }
    }

    private static string? ExtractCommonName(nint name)
    {
        // The LAST CN, matching what every X.509 consumer does with a multi-CN subject: -1 starts
        // the scan, and each result seeds the next until there are no more.
        int index = -1;
        for (int next = BoringSsl.X509_NAME_get_index_by_NID(name, BoringSsl.NID_commonName, -1);
             next >= 0;
             next = BoringSsl.X509_NAME_get_index_by_NID(name, BoringSsl.NID_commonName, next))
        {
            index = next;
        }

        if (index < 0)
        {
            return null;
        }

        nint entry = BoringSsl.X509_NAME_get_entry(name, index);
        if (entry == 0)
        {
            return null;
        }

        nint asn1 = BoringSsl.X509_NAME_ENTRY_get_data(entry);
        if (asn1 == 0)
        {
            return null;
        }

        // Decoded rather than read raw: a CN is PrintableString, UTF8String or BMPString depending
        // on the issuer, and only this normalises all three to UTF-8.
        nint utf8;
        int length = BoringSsl.ASN1_STRING_to_UTF8(&utf8, asn1);
        if (length < 0)
        {
            return null;
        }

        try
        {
            var span = new ReadOnlySpan<byte>((void*)utf8, length);
            if (length == 0 || span.IndexOf((byte)0) >= 0)
            {
                // Empty is not an identity, and an embedded NUL is an attempt to be read as two
                // different names by two different consumers. Neither is reported as a name.
                return null;
            }

            string common = System.Text.Encoding.UTF8.GetString(span);

            // No control characters. This is the value documented as the one to authorize on, and
            // the thing callers do next to authorizing is log it - so a CN carrying CR or LF forges
            // log lines, and one carrying it into a header splits the response. PeerSubject escapes
            // these on its way through X509_NAME_oneline, which left the accessor sold as the safe
            // one as the only raw one. Refusing beats sanitising: a name that had to be rewritten
            // to be safe is not the name that was presented.
            foreach (char c in common)
            {
                if (char.IsControl(c))
                {
                    return null;
                }
            }

            return common;
        }
        finally
        {
            BoringSsl.OPENSSL_free(utf8);
        }
    }

    internal TlsSession(nint ssl, nint rbio, nint wbio, TcpConnection conn)
    {
        _ssl = ssl;
        _rbio = rbio;
        _wbio = wbio;
        _conn = conn;
        _generation = conn.Generation;
        conn.Tls = this;
    }

    internal void AttachHandle(GCHandle handle) => _handle = handle;

    internal void MarkTxEnabled() => KernelTx = true;

    /// <summary>
    /// Feed one ciphertext slice and return everything that decrypts, behind what the handshake
    /// decrypted if nothing took that yet (<see cref="DrainPlaintext"/>). The returned span is valid
    /// until the next call. Empty spans are normal (partial record); check <see cref="Closed"/>.
    /// </summary>
    public ReadOnlySpan<byte> Decrypt(byte* ciphertext, int length)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        // With kTLS RX the kernel already decrypted this; recv handed us plaintext. Feeding it to
        // BoringSSL would be feeding plaintext to a record parser.
        if (KernelRx)
        {
            var plaintext = new ReadOnlySpan<byte>(ciphertext, length);
            return _plainLen == 0 ? plaintext : BehindHandshake(plaintext);
        }

        BoringSsl.BIO_write(_rbio, ciphertext, length);
        DrainPending();
        return DrainPlaintext();
    }

    // Once a connection at most, when nothing took what the handshake decrypted.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private ReadOnlySpan<byte> BehindHandshake(ReadOnlySpan<byte> plaintext)
    {
        if (_plain.Length - _plainLen < plaintext.Length)
        {
            Array.Resize(ref _plain, _plainLen + plaintext.Length);
        }
        plaintext.CopyTo(_plain.AsSpan(_plainLen));
        _plainLen += plaintext.Length;
        return DrainPlaintext();
    }

    /// <summary>
    /// Plaintext decrypted during the handshake's final flight, if any. Handed out once: a <see cref="TlsConnectionDualPipe"/>
    /// made afterwards starts after it. To have the pipe read it too, put a <see cref="TlsProloguePipeReader"/> with it over
    /// the pipe's input.
    /// </summary>
    public ReadOnlySpan<byte> DrainPlaintext()
    {
        ReadOnlySpan<byte> plaintext = _plain.AsSpan(0, _plainLen);
        _plainLen = 0;
        return plaintext;
    }

    /// <summary>
    /// Feed one ciphertext slice and decrypt straight into <paramref name="writer"/>, returning the
    /// plaintext byte count. Same contract as <see cref="Decrypt"/> otherwise: an empty result is
    /// normal for a partial record, and <see cref="Closed"/> reports a clean close_notify.
    /// </summary>
    /// <remarks>
    /// The point of this over <see cref="Decrypt"/> is one fewer copy. <see cref="Decrypt"/> has to
    /// land the plaintext in <c>_plain</c> and hand back a span, so a caller feeding a pipe copies
    /// it a second time; here BoringSSL writes into the pipe's own memory and there is no
    /// intermediate. Callers with nowhere better to put the bytes still want <see cref="Decrypt"/>.
    /// </remarks>
    public int DecryptInto(byte* ciphertext, int length, PipeWriter writer)
    {
        int total = _plainLen;
        if (total > 0)
        {
            writer.Write(DrainPlaintext());   // what the handshake decrypted, if nothing took it
        }

        if (KernelRx)
        {
            new ReadOnlySpan<byte>(ciphertext, length).CopyTo(writer.GetSpan(length));
            writer.Advance(length);
            return total + length;
        }

        BoringSsl.BIO_write(_rbio, ciphertext, length);

        while (true)
        {
            // Whatever the segment has left: asking for a whole record's 16 KiB started a new segment
            // per record, however small. SSL_read keeps what does not fit for the next call.
            Span<byte> destination = writer.GetSpan();

            int n, error;
            fixed (byte* p = destination)
            {
                // Synchronous, so the pin lasts only for the call.
                n = BoringSsl.Read(_ssl, p, destination.Length, out error);
            }

            if (n > 0)
            {
                writer.Advance(n);
                total += n;
                continue;
            }

            if (!ShouldKeepReading(error))
            {
                return total;
            }
        }
    }

    /// <summary>
    /// How many COMPLETE TLS records are pending in the read BIO, and how many bytes the record after
    /// them still lacks (0 when nothing is left over). Inspects the BIO's buffer through
    /// BIO_CTRL_INFO rather than consuming it.
    /// </summary>
    /// <remarks>
    /// This is what makes the kTLS RX handoff possible. Records the handshake already pulled off
    /// the socket are invisible to the kernel, so the sequence number it starts at has to account
    /// for them - and a PARTIAL record left behind cannot be accounted for at all, because its
    /// first bytes are gone and the kernel would start reading in its middle. The handshake waits
    /// for the rest of it before handing over.
    /// </remarks>
    internal int CountPendingRecords(out int missing)
    {
        missing = 0;

        byte* buffer;
        long available = BoringSsl.BIO_ctrl(_rbio, BoringSsl.BIO_CTRL_INFO, 0, &buffer);
        if (available <= 0 || buffer == null)
        {
            return 0;
        }

        int records = 0;
        long offset = 0;

        while (offset + 5 <= available)
        {
            // TLSCiphertext: type(1) legacy_version(2) length(2), then `length` encrypted bytes.
            int length = (buffer[offset + 3] << 8) | buffer[offset + 4];
            if (offset + 5 + length > available)
            {
                missing = (int)(offset + 5 + length - available);   // the record is not all here
                return records;
            }

            records++;
            offset += 5 + length;
        }

        missing = (int)(offset < available ? offset + 5 - available : 0);   // the header is cut
        return records;
    }

    /// <summary>
    /// Stage <paramref name="plaintext"/> into the connection's write slab, correctly for whichever
    /// backend this session ended up with: under kTLS TX it goes in as-is and the kernel makes the
    /// records on send; otherwise BoringSSL encrypts here and the records go in. The one write call
    /// that is right in both modes - handlers should not branch on <see cref="KernelTx"/>.
    /// </summary>
    /// <remarks>
    /// The BoringSSL branch is where the extra copy the kTLS write path avoids actually lives:
    /// BoringSSL encrypts into its write BIO first, and BIO_read then moves the records into the
    /// slab. Two passes over the bytes instead of one - though BIO_read at least writes directly
    /// into the slab rather than through an intermediate of ours.
    /// </remarks>
    public void Write(TcpConnection connection, ReadOnlySpan<byte> plaintext)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        // Empty is a no-op either way. It must not reach SSL_write: zero-length is an error there,
        // not a no-op, and a fixed over an empty span hands it a null pointer to boot.
        if (plaintext.IsEmpty)
        {
            return;
        }

        if (KernelTx)
        {
            connection.Write(plaintext);
            return;
        }

        // A BoringSSL session is not thread-safe, and the reactor decrypts with this one (#249).
        if (!connection.Reactor.OnReactorThread)
        {
            throw new InvalidOperationException(
                "TlsSession.Write encrypts with BoringSSL, which the reactor uses for this session: call it on the reactor thread, or write through TlsConnectionDualPipe, whose flush is handed to the reactor.");
        }

        WriteEncrypted(connection, plaintext);
    }

    /// <summary>Encrypt unconditionally. Only <see cref="TlsEncryptingPipeWriter"/> wants this -
    /// it is constructed solely when kTLS is off, so the mode check would always be true.</summary>
    /// <remarks>
    /// Nothing on a closed connection: what is written then can't be sent, and encrypting it would spend the session's
    /// sequence numbers on records that are dropped, after which anything the peer is sent, a close_notify included,
    /// would not decrypt. It is dropped here, before encryption, as the connection drops a closed one's plaintext.
    /// </remarks>
    internal void WriteEncrypted(TcpConnection connection, ReadOnlySpan<byte> plaintext)
    {
        if (connection.IsClosed)
        {
            return;
        }

        fixed (byte* p = plaintext)
        {
            if (BoringSsl.Write(_ssl, p, plaintext.Length, out _) <= 0)
            {
                throw new IOException($"TLS encrypt failed: {BoringSsl.LastError()}");
            }
        }

        StageRecords(connection);
    }

    /// <summary>
    /// Moves the records waiting in the write BIO into the connection's slab, and returns the bytes staged.
    /// </summary>
    internal int StageRecords(TcpConnection connection)
    {
        int staged = 0;
        while (true)
        {
            int pending = (int)BoringSsl.BIO_ctrl_pending(_wbio);
            if (pending <= 0)
            {
                return staged;
            }

            int chunk = Math.Min(pending, 16 * 1024);
            Span<byte> destination = connection.GetSpan(chunk);

            int n;
            fixed (byte* d = destination)
            {
                n = BoringSsl.BIO_read(_wbio, d, chunk);
            }

            if (n <= 0)
            {
                return staged;
            }
            connection.Advance(n);
            staged += n;
        }
    }

    /// <summary>
    /// Classify a non-positive read. False means stop and wait for more ciphertext; a genuine
    /// protocol failure throws.
    /// </summary>
    /// <remarks>
    /// Takes the error the operation itself reported rather than asking again: the queue is shared
    /// by every connection on this reactor, so a second look can answer about somebody else.
    ///
    /// The distinction this draws used to be missing: every error except ZERO_RETURN was treated as
    /// "record incomplete", so a bad MAC or a malformed record was indistinguishable from needing
    /// more bytes. A corrupted stream then looked like a connection that had simply gone quiet, and
    /// a caller pumping a pipe would wait on it forever.
    /// </remarks>
    private bool ShouldKeepReading(int err)
    {
        switch (err)
        {
            case BoringSsl.SSL_ERROR_WANT_READ:
            case BoringSsl.SSL_ERROR_WANT_WRITE:
                return false;   // normal: the record is not complete yet

            case BoringSsl.SSL_ERROR_ZERO_RETURN:
                Closed = true;  // clean close_notify
                return false;

            default:
                throw new IOException($"TLS decrypt failed (error {err}): {BoringSsl.LastError()}");
        }
    }

    internal void DrainPending()
    {
        while (true)
        {
            if (_plain.Length - _plainLen < 4 * 1024)
            {
                if (_plain.Length >= MaxPlaintextBytes)
                {
                    throw new IOException($"TLS plaintext exceeds {MaxPlaintextBytes} bytes in one decrypt");
                }
                Array.Resize(ref _plain, Math.Min(_plain.Length * 2, MaxPlaintextBytes));
            }

            int n, error;
            fixed (byte* p = _plain)
            {
                n = BoringSsl.Read(_ssl, p + _plainLen, _plain.Length - _plainLen, out error);
            }

            if (n > 0)
            {
                _plainLen += n;
                continue;
            }

            if (!ShouldKeepReading(error))
            {
                return;
            }
        }
    }

    /// <summary>
    /// Frees BoringSSL's state for the session and zeroes its secrets. It sends nothing: <see cref="ShutdownWrite"/> sends the
    /// close_notify. A session its application doesn't dispose is disposed once its connection has ended, on the connection's
    /// reactor: like the connection, it is not to be used after its handler's task has ended. After it, <see cref="Decrypt"/>,
    /// <see cref="Write"/>, <see cref="NegotiatedProtocolVersion"/> and <see cref="NegotiatedCipherSuiteId"/> throw
    /// <see cref="ObjectDisposedException"/>; what the handshake captured stays readable.
    /// </summary>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;

        if (_conn.Tls == this)
        {
            _conn.Tls = null;   // the connection's end has nothing left to dispose
        }

        // The traffic secrets exist for the kTLS handoff; by teardown they are either programmed
        // into the kernel (and zeroed there) or were never needed. Do not leave them on the heap.
        ZeroSecrets();

        BoringSsl.SSL_free(_ssl);   // frees both BIOs
        if (_handle.IsAllocated)
        {
            _handle.Free();
        }
    }

    internal void ZeroSecrets()
    {
        if (ServerSecret is not null)
        {
            CryptographicOperations.ZeroMemory(ServerSecret);
            ServerSecret = null;
        }
        if (ClientSecret is not null)
        {
            CryptographicOperations.ZeroMemory(ClientSecret);
            ClientSecret = null;
        }
    }

    /// <summary>
    /// Ends the writing as TLS asks: a close_notify after what was flushed, then the FIN; the read side stays open. What was
    /// written and not flushed isn't sent, and then no close_notify goes before the FIN, so a cut answer isn't certified
    /// whole. After a client record failed to decrypt, BoringSSL's fatal alert goes in place of the close_notify, unless
    /// records were left unflushed. For a handler that writes with <see cref="Write"/>, as <see cref="Dispose"/> sends no
    /// close_notify. Reactor thread only: from another, switch to it first (<c>await new ReactorSwitch(connection.Reactor)</c>).
    /// </summary>
    public void ShutdownWrite() => EndWrites(default, closeNotify: !_conn.HasUnflushed);

    // The one place a close_notify is made, never once the FIN is decided or one is on the ring: the kTLS alert, or over
    // BoringSSL what the writer still holds and the close_notify, queued to go out after what the kernel has. Over BoringSSL
    // an end without one still sends what BoringSSL made itself, as a fatal alert. Reactor thread.
    internal void EndWrites(ReadOnlySpan<byte> unflushed, bool closeNotify)
    {
        if (!IsCurrentLife)
        {
            return;
        }

        if (!_conn.WriteSideEnded && !_conn.CloseNotifyInFlight && !_disposed)
        {
            if (!KernelTx)
            {
                // Not past records left unflushed, which don't go: what BoringSSL sealed after them wouldn't decrypt.
                if (!_conn.HasUnflushed && EncryptTail(unflushed, closeNotify) is { } records)
                {
                    _conn.QueueCloseNotify(records);
                }
            }
            else if (closeNotify)
            {
                // BoringSSL decides here too: none after the fatal alert it made, with keys the kernel doesn't have, for a
                // record of the peer's that failed to decrypt.
                if (BoringSsl.SSL_shutdown(_ssl) >= 0)
                {
                    _conn.QueueCloseNotify(record: null);
                }
                else
                {
                    BoringSsl.ERR_clear_error();   // the reactor's error queue is every connection's
                }
            }
        }
        _conn.ShutdownWrite();
    }

    // What BoringSSL has left to send, in a pinned array the ring sends; null when there is none. With a close_notify, the
    // plaintext not flushed and the close_notify; either way what BoringSSL made itself and nothing sent, as the fatal alert
    // a record of the peer's that failed to decrypt leaves, which a failed session sends in place of the rest.
    private byte[]? EncryptTail(ReadOnlySpan<byte> unflushed, bool closeNotify)
    {
        // SSL_shutdown mid-handshake would leave an error on the reactor's shared queue.
        if (closeNotify && BoringSsl.SSL_in_init(_ssl) == 0)
        {
            fixed (byte* p = unflushed)
            {
                if (unflushed.Length > 0 && BoringSsl.Write(_ssl, p, unflushed.Length, out _) <= 0)
                {
                    BoringSsl.ERR_clear_error();   // a failed session encrypts nothing more, nor a close_notify
                }
                else if (BoringSsl.SSL_shutdown(_ssl) < 0)
                {
                    BoringSsl.ERR_clear_error();   // the plaintext's records still go, without a close_notify
                }
            }
        }

        int pending = (int)BoringSsl.BIO_ctrl_pending(_wbio);
        if (pending <= 0)
        {
            return null;
        }

        byte[] records = GC.AllocateUninitializedArray<byte>(pending, pinned: true);
        int n;
        fixed (byte* r = records)
        {
            n = BoringSsl.BIO_read(_wbio, r, pending);
        }
        return n == pending ? records : null;
    }

    // A TLS pipe's cancel, from any thread: a close_notify after what was flushed, then the TCP abort.
    internal void CancelEnd() => _conn.Reactor.ScheduleOnReactor(s_cancelEnd, this);

    private static readonly Action<object?> s_cancelEnd = static state => ((TlsSession)state!).CancelEndOnReactor();

    private void CancelEndOnReactor() => Reactor.Current?.TcpAbort(_conn, _generation, this);
}
