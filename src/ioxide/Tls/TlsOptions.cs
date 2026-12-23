namespace ioxide.tls;

/// <summary>
/// How <see cref="TlsService"/> terminates TLS. Hand the same instance to every reactor's <see cref="TlsService.Start"/>:
/// those reactors then share one set of contexts, so a session ticket resumes on any of them, and a certificate rotation
/// on one reaches all of them.
/// </summary>
public sealed class TlsOptions
{
    /// <summary>PEM certificate chain file. Exactly one of this and <see cref="CertificatePem"/>
    /// must be set - <see cref="TlsService.Start"/> refuses anything else.</summary>
    public string? CertificatePath { get; init; }

    /// <summary>PEM private key file. Exactly one of this and <see cref="KeyPem"/> must be set.</summary>
    public string? KeyPath { get; init; }

    /// <summary>
    /// The certificate chain as PEM text, leaf first - the in-memory alternative to
    /// <see cref="CertificatePath"/>, for hosts that carry certificates as data (an
    /// <c>X509Certificate2</c> export, a secrets store) rather than as files on disk.
    /// </summary>
    public string? CertificatePem { get; init; }

    /// <summary>The private key as PEM text - the in-memory alternative to <see cref="KeyPath"/>.</summary>
    public string? KeyPem { get; init; }

    /// <summary>
    /// Further certificates, chosen by the name the client asked for - Server Name Indication
    /// (RFC 6066 3.1), which is what lets one address serve several hosts over TLS.
    /// </summary>
    /// <remarks>
    /// The certificate above remains the DEFAULT, and answers a client that sent no name or asked
    /// for one this table does not hold. Refusing an unknown name is not done here: a server that
    /// aborts the handshake on it cannot serve a bare IP or an alias, and the client would see a
    /// connection failure rather than a certificate it can reason about.
    ///
    /// Names are matched case-insensitively and exactly - a wildcard certificate covers its names
    /// through the certificate itself, not through this table. Keys are hostnames only: SNI carries
    /// no port, and a literal IP address is not a legal SNI value (RFC 6066 3.1).
    ///
    /// Keys must be ASCII, which is what SNI carries: an international name belongs here in its
    /// A-label form (<c>xn--</c>...), the form a client actually sends. A key no client could ask
    /// for - one containing <c>*</c>, an IP address, a non-ASCII name, or one over 255 bytes - is
    /// refused, naming it, rather than built and never served. So are two keys differing only in
    /// case, since only the first could ever be served.
    ///
    /// Each entry costs one BoringSSL context. Selection at handshake time is a short linear scan
    /// over the names as UTF-8 bytes, on the reactor thread, with no managed allocation - a
    /// dictionary would mean decoding the name into a string first, which is the allocation the
    /// shape exists to avoid. Contexts are rebuilt whenever the certificates are replaced.
    /// </remarks>
    public IReadOnlyDictionary<string, TlsCertificate>? CertificatesByHost { get; init; }

    /// <summary>
    /// Protocols this port serves, MOST PREFERRED FIRST. The client sends what it supports and the
    /// server picks; listing <c>["h2", "http/1.1"]</c> means a browser offering both gets HTTP/2.
    ///
    /// Order is the only preference ALPN has - RFC 7301 carries a plain ordered list with no
    /// quality values, so there is nothing weight-like to express. Server preference wins here
    /// (this list is walked, and the first entry the client also offered is chosen), which is what
    /// nginx and Kestrel do: the server knows which protocol it serves better.
    ///
    /// A client offering nothing we list gets no ALPN extension back and continues without one,
    /// rather than being rejected - it may still speak HTTP/1.1 perfectly well.
    /// </summary>
    public string[] Alpn { get; init; } = ["http/1.1"];

    /// <summary>
    /// How long a connection may take to finish its TLS handshake before the server gives up on
    /// it, in milliseconds. 0 disables the sweep.
    ///
    /// The default exists because the handshake read has no deadline of its own: a peer that opens
    /// a connection and then sends nothing, or dribbles a ClientHello a byte at a time, otherwise
    /// holds a connection, its SSL object and its BIOs for as long as it cares to. That is cheap
    /// to do and not cheap to absorb, and it is the one part of a TLS server reachable before any
    /// authentication has happened.
    ///
    /// Enforced on the reactor's timer, so the granularity is the tick (~250 ms) and a connection
    /// is closed at the first tick after its deadline rather than exactly on it.
    ///
    /// The deadline ends with the handshake. The <see cref="KernelRx"/> handoff that may follow it
    /// is bounded on its own, and from there the connection is the handler's.
    /// </summary>
    public int HandshakeTimeoutMs { get; init; } = 10_000;

    /// <summary>
    /// Lowest TLS version this server will negotiate.
    ///
    /// <see cref="TlsProtocolVersion.Default"/> keeps BoringSSL's own floor, which on a current
    /// build is TLS 1.2. <see cref="TlsProtocolVersion.Tls13"/> turns the server into 1.3-only,
    /// which is what a deployment that has to state a posture usually wants: it removes every
    /// TLS 1.2 ciphersuite, renegotiation, and static-RSA key exchange in one setting rather than
    /// leaving them to be excluded one at a time through <see cref="CipherList"/>.
    ///
    /// <see cref="KernelTx"/> already pins 1.3, so setting this to
    /// <see cref="TlsProtocolVersion.Tls12"/> alongside it is a contradiction and is refused at
    /// <see cref="TlsService.Start"/> rather than silently losing to whichever runs last.
    /// </summary>
    public TlsProtocolVersion MinProtocolVersion { get; init; } = TlsProtocolVersion.Default;

    /// <summary>
    /// TLS 1.3 ciphersuites to offer, in preference order and in BoringSSL's naming, e.g.
    /// <c>"TLS_AES_128_GCM_SHA256:TLS_AES_256_GCM_SHA384"</c>. Null keeps BoringSSL's defaults.
    ///
    /// Separate from <see cref="CipherList"/> because BoringSSL keeps the two lists separate: a 1.3
    /// suite named here does not restrict a 1.2 handshake and vice versa, so a server that means
    /// to constrain both has to say both - or set <see cref="MinProtocolVersion"/> to
    /// <see cref="TlsProtocolVersion.Tls13"/> and be done.
    ///
    /// Refused together with <see cref="KernelTx"/>, which requires exactly
    /// <c>TLS_AES_128_GCM_SHA256</c> to derive kernel keys.
    /// </summary>
    public string? CipherSuites { get; init; }

    /// <summary>
    /// Ciphers for TLS 1.2 and below, in BoringSSL's cipher-list syntax. Null keeps BoringSSL's
    /// defaults. Has no effect on a 1.3 handshake - see <see cref="CipherSuites"/>.
    /// </summary>
    public string? CipherList { get; init; }

    /// <summary>
    /// PEM bundle of trust anchors that CLIENT certificates are validated against - mutual TLS.
    /// Null (the default) means no client certificate is ever requested and the handshake is
    /// exactly what it was.
    ///
    /// Setting this asks every client for a certificate and rejects one whose chain does not
    /// validate. Whether a client offering NOTHING is also rejected is
    /// <see cref="RequireClientCertificate"/>.
    ///
    /// The subject names are also sent in the CertificateRequest, so a client holding several
    /// certificates can pick the one this server accepts rather than guessing.
    /// <see cref="ClientCaPem"/> sends the same hint.
    ///
    /// What validation covers: the chain builds to one of these anchors, the signatures verify,
    /// and the certificate is inside its validity window. What it does NOT cover is REVOCATION -
    /// no CRL is fetched and no OCSP request is made, so a certificate revoked by its issuer keeps
    /// being accepted until it expires. A deployment that needs revocation has to bound it some
    /// other way: short-lived certificates, or an application check against its own source of
    /// truth keyed on <see cref="TlsSession.PeerCommonName"/>.
    /// </summary>
    public string? ClientCaPath { get; init; }

    /// <summary>
    /// Client trust anchors as PEM text - the in-memory alternative to <see cref="ClientCaPath"/>,
    /// matching how the server's own certificate can come from either. Set at most one of the two.
    ///
    /// Neither source checks revocation. The one difference to design around is lifetime: a path is
    /// re-read whenever a context is built, so replacing the file changes who is trusted at the next
    /// rotation, whereas PEM text is a value and does not move.
    ///
    /// This route parses the PEM itself rather than handing the bytes to BoringSSL's file loader,
    /// and reads a bundle as a path is read: <c>CERTIFICATE</c> and <c>TRUSTED CERTIFICATE</c>
    /// blocks are both trusted, a byte-order mark is ignored, an issuer the bundle repeats is hinted
    /// once, and a malformed block is refused outright rather than silently ending the bundle. One
    /// difference remains: an anchor from a <c>TRUSTED CERTIFICATE</c> block is also hinted here,
    /// where the file route's hint loader skips that block.
    /// </summary>
    public string? ClientCaPem { get; init; }

    /// <summary>
    /// With client anchors configured, whether a client that presents NO certificate is refused
    /// during the handshake.
    ///
    /// False - the default - lets it connect unauthenticated and leaves the decision to the
    /// application, which reads <see cref="TlsSession.PeerCommonName"/> and can serve a public
    /// route while refusing a protected one. True refuses at the handshake, before a single byte
    /// of request has been read.
    ///
    /// Ignored when no anchors are set: there would be nothing to validate against.
    /// </summary>
    public bool RequireClientCertificate { get; init; }

    /// <summary>
    /// Let the kernel decrypt inbound records too. Off by default, experimental, and it requires
    /// <see cref="KernelTx"/>: RX is programmed at the same handoff as TX and rides on the TCP_ULP
    /// the TX handoff attaches, so asking for RX alone is refused at
    /// <see cref="TlsService.Start"/>.
    ///
    /// With both on, an ordinary recv returns PLAINTEXT and <see cref="TlsSession.Decrypt"/> is a
    /// no-op - plaintext then lands directly in ring memory, so the zero-copy reader works on TLS
    /// connections exactly as it does on cleartext ones.
    ///
    /// Two reasons it is opt-in even where <see cref="KernelTx"/> is.
    ///
    /// The handoff must land on a record boundary. Whatever the handshake already pulled off the
    /// socket is invisible to the kernel: BoringSSL decrypts it, and the record sequence the kernel
    /// starts at accounts for it. When what arrived ends inside a record, the handshake waits for
    /// the rest of that record before handing over, for about a second; a connection whose rest
    /// takes longer, whose records keep arriving cut past 1 MiB, or whose FIN arrives meanwhile,
    /// stays on the userspace path.
    ///
    /// And the kernel hands over a record that isn't application data - an alert, a TLS 1.3 KeyUpdate -
    /// only through recvmsg with a TLS_GET_RECORD_TYPE control message. The reactor's TCP hot path
    /// uses IORING_OP_RECV, which carries none, so the kernel stops it there with EIO, and the reactor
    /// reads that record then. A close_notify ends the client's input and leaves the connection, as
    /// under BoringSSL: the handler can still answer, and <see cref="TlsSession.Closed"/> says so. Any
    /// other alert ends the connection. A KeyUpdate isn't supported yet: the kernel decrypts nothing
    /// more until it is given the next key, so a client that sends one loses the connection. A record
    /// that fails to decrypt ends the connection as the client's FIN does, logged (IOX-TLS-001): the
    /// client gets no alert, where BoringSSL sends it bad_record_mac, and the handler no error.
    /// </summary>
    public bool KernelRx { get; init; }

    /// <summary>
    /// Let the kernel encrypt outbound records. <b>Off by default</b> - TLS is BoringSSL in both
    /// directions unless you turn this on.
    ///
    /// It used to default on, which made ioxide's TLS asymmetric: the kernel encrypted, the library
    /// decrypted. That asymmetry is now something you opt into rather than something you inherit,
    /// because it is not free and it was not faster. Measured on loopback, HTTP/1.1, 4 reactors:
    /// kTLS costs 12-29% more CPU per request than BoringSSL at 8-64 KiB responses and about 5%
    /// more at 64 B and 256 KiB - never less. What it constrains is
    /// the part that matters: the Linux <c>tls</c> module has to be present, TLS 1.3 only, one
    /// ciphersuite, and session resumption is disabled because a ticket would consume a record
    /// sequence number and desynchronise the handoff.
    ///
    /// Turn it on for what it is actually for, <c>sendfile</c>, which those measurements do not
    /// exercise. A network card that encrypts is no reason to: as of 7.0, Linux lets one do that for
    /// TLS 1.2 only.
    ///
    /// <b>It is asked for here and granted per connection.</b> The kernel's TLS attaches only to an
    /// established socket, so a client whose FIN came in with its Finished - one that sent its
    /// request and half-closed - is served by BoringSSL both ways. <see cref="TlsSession.KernelTx"/>
    /// says which a connection got.
    ///
    /// <b>That decides what a handler may write.</b> Where the kernel produces the records, plaintext
    /// can go straight to the connection; where BoringSSL does, it has to be encrypted first.
    /// <see cref="TlsSession.Write"/> is correct either way and is what samples use. A handler that
    /// writes to the connection itself (<c>connection.Write</c>, <c>GetSpan</c>, <c>ReadFileAsync</c>)
    /// has to go by the session, not by this option: on a connection BoringSSL encrypts, those calls
    /// put CLEARTEXT on the wire. A <see cref="TlsConnectionDualPipe"/> goes by the session itself.
    ///
    /// <b>An end made right after a large answer can cut its last record.</b> When the client reads slower than
    /// the server writes and the send buffer fills partway through a record, the kernel reports the record as sent
    /// and pushes the rest of it later, but doesn't hold the FIN behind it. An end made then (a close_notify, a
    /// faulted completion, an abort or the handler's return) can lose that record, up to 16 KiB, and the
    /// close_notify with it: the client sees a TLS error. It is a limit of the kernel's TLS; BoringSSL isn't affected.
    ///
    /// <b>Before Linux 6.14 a client can't renew the server's key.</b> The kernel takes one key a connection there, so one
    /// whose client asks for the next (a TLS 1.3 KeyUpdate with <c>update_requested</c>) ends at the server's next flush,
    /// logged as <c>IOX-TLS-004</c>. From 6.14 on, and with BoringSSL, the server answers with its own KeyUpdate.
    /// </summary>
    public bool KernelTx { get; init; }
}
