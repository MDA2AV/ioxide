using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using ioxide;

namespace ioxide.ngtcp2;

/// <summary>
/// ngtcp2-backed QUIC engine (server side): loads a certificate/key into a native engine handle and
/// produces the <see cref="QuicConnectionFactory"/> the reactor's QUIC transport calls to adopt new
/// connections. One engine per server; it holds the picotls context every connection shares.
///
/// Usage:
/// <code>
/// var engine = new QuicEngine("cert.pem", "key.pem", cidLength: 8);
/// var config = new ServerConfig
/// {
///     Quic = new QuicOptions { Port = 443, LocalCidLength = 8,
///         ConnectionFactory = engine.CreateFactory(reactor => new MyConnection(engine)) }
/// };
/// </code>
/// </summary>
public sealed unsafe class QuicEngine : IDisposable
{
    private nint _engine;   // iq_engine*

    // Set once a factory exists, which is the point past which reactors may read the SNI table.
    // Volatile: AddHost may run on another thread than CreateFactory, and a stale read there lets
    // it realloc the host array while reactor threads are walking it.
    private volatile bool _serving;

    // How many names the CURRENT generation answers for: what tells ReplaceCertificates that a
    // caller passing no table forgot it. Written under _rotation.
    private int _hostCount;

    // Serialises rotations against each other, AddHost and disposal. Handshakes never take it: they
    // read one pointer. Without it two rotations can each link the SAME predecessor, and the one
    // left out of the chain the engine frees is lost and leaked.
    private readonly Lock _rotation = new();

    // Named when a rotation fails, since every rotation reads it again.
    private readonly string? _clientCaPemPath;

    private readonly ConditionalWeakTable<Reactor, ReactorHandshakes> _handshakes = new();

    /// <summary>CID length this endpoint mints; must match <see cref="QuicOptions.LocalCidLength"/>.</summary>
    public uint CidLength { get; }

    /// <summary>
    /// How many handshakes a reactor has open before it asks a new client to prove its address first, with a Retry
    /// (RFC 9000 8.1.2). The Retry costs that client a round trip, and leaves nothing here until the client is back.
    /// 0 asks every client, <see cref="int.MaxValue"/> none but those whose ClientHello arrives out of order.
    /// </summary>
    public int OpenHandshakesBeforeRetry
    {
        get;
        init
        {
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            field = value;
        }
    } = 128;

    /// <summary>
    /// alpn: the protocols this server accepts, preference-ordered (e.g. ["h3"]). A client offering
    /// none of them fails the handshake with no_application_protocol (RFC 9001 §8.1). Null/empty:
    /// accept whichever protocol the client offers first.
    /// </summary>
    /// <param name="clientCaPemPath">
    /// PEM bundle that client certificates are validated against, as a path - mutual TLS. Null (the
    /// default), with <paramref name="clientCaPem"/> also null, leaves it off.
    ///
    /// QUIC settles client authentication during the handshake (RFC 9001 section 4.4), so this is
    /// a property of the whole connection: there is no asking for a certificate later.
    ///
    /// Validation covers the chain to one of these anchors, its signatures and the validity window.
    /// It does NOT cover REVOCATION - no CRL is fetched and no OCSP request is made, so a revoked
    /// certificate keeps being accepted until it expires. Bound it another way: short-lived
    /// certificates, or an application check keyed on
    /// <see cref="QuicEngineConnection.PeerCommonName"/>.
    ///
    /// Read again from the path by every <see cref="ReplaceCertificates"/>, so an edit to the
    /// bundle takes effect at the next rotation.
    /// </param>
    /// <param name="clientCaPem">
    /// The same trust anchors as PEM text, in place of <paramref name="clientCaPemPath"/>; set at
    /// most one of the two. Unlike the path, this is data: a rotation keeps these anchors as they were.
    /// </param>
    /// <param name="requireClientCertificate">
    /// With a CA configured, whether a client offering no certificate is refused during the
    /// handshake. False lets it connect unauthenticated and leaves the decision to the application,
    /// which can read <see cref="QuicEngineConnection.PeerCommonName"/>. Either way a
    /// CertificateRequest goes out; what this decides is whether an empty answer ends the handshake.
    /// </param>
    /// <param name="handshakeTimeoutMs">
    /// How long a connection may spend NOT finishing its handshake before the engine drops it; 0
    /// disables the bound. Defaults to 10 seconds.
    /// </param>
    public QuicEngine(string certPemPath, string keyPemPath, uint cidLength = 8, string[]? alpn = null,
        string? clientCaPemPath = null, bool requireClientCertificate = false,
        string? clientCaPem = null, int handshakeTimeoutMs = 10_000)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(handshakeTimeoutMs);

        if (clientCaPemPath is not null && clientCaPem is not null)
        {
            throw new ArgumentException(
                "At most one client CA source: set clientCaPemPath or clientCaPem, not both.", nameof(clientCaPem));
        }

        // Requiring a certificate with nothing to validate it against would accept whatever a
        // client sent - a port that reads as authenticated and is not.
        if (requireClientCertificate && clientCaPemPath is null && clientCaPem is null)
        {
            throw new ArgumentException(
                "requireClientCertificate needs trust anchors: set clientCaPemPath or clientCaPem, " +
                "or drop requireClientCertificate.", nameof(requireClientCertificate));
        }

        // QUIC caps a connection ID at 20 bytes and ngtcp2_cid is sized to exactly that, so a
        // longer one would overrun a stack struct while minting the server's CID. Zero-length is
        // legal QUIC but not here: the reactor routes inbound datagrams by CID prefix.
        if (cidLength is < 1 or > 20)
        {
            throw new ArgumentOutOfRangeException(nameof(cidLength), cidLength,
                "QUIC connection ID length must be 1..20 bytes.");
        }

        Ngtcp2.RequireAbi();

        CidLength = cidLength;
        _clientCaPemPath = clientCaPemPath;

        byte[] alpnWire = AlpnWire(alpn);
        fixed (byte* pAlpn = alpnWire)
        {
            _engine = Ngtcp2.iq_engine_new_mtls(certPemPath, keyPemPath, (nuint)cidLength,
                alpnWire.Length > 0 ? pAlpn : null, (nuint)alpnWire.Length,
                clientCaPemPath, clientCaPem, requireClientCertificate ? 1 : 0,
                QuicEngineConnection.EngineCallbacks(server: true));
        }
        if (_engine == 0)
        {
            throw new InvalidOperationException(
                $"ioxide.ngtcp2: engine init failed (cert '{certPemPath}', key '{keyPemPath}'"
                + (clientCaPemPath is not null ? $", client CA '{clientCaPemPath}')"
                    : clientCaPem is not null ? ", client CA from PEM text)" : ")"));
        }

        // ngtcp2 leaves handshake_timeout at UINT64_MAX, and the transport's idle sweep is refreshed
        // by any datagram, including ones ngtcp2 discards: without this, one packet per interval
        // keeps a half-open handshake alive forever.
        Ngtcp2.iq_engine_set_handshake_timeout(_engine, (ulong)handshakeTimeoutMs * 1_000_000UL);
    }

    /// <summary>
    /// Serves <paramref name="certificatePath"/> to clients asking for <paramref name="host"/> by
    /// name, instead of the certificate this engine was built with - Server Name Indication
    /// (RFC 6066 3.1), which is what lets one UDP port answer for several hosts.
    /// </summary>
    /// <remarks>
    /// Call before <see cref="CreateFactory()"/>, and this REFUSES afterwards: the table is read
    /// during the handshake on whichever reactor the connection landed on, with no lock, and a
    /// write beside those reads is a native use-after-free.
    ///
    /// The certificate given to the constructor stays the default: a client that sends no name, or
    /// asks for one not registered here, is answered with it rather than refused. Client
    /// verification carries over unchanged.
    ///
    /// A name already registered is refused rather than shadowed. So is a name no client could ask
    /// for - one containing <c>*</c>, an IP address, a non-ASCII name, or one over 255 bytes - since
    /// the table is matched exactly.
    ///
    /// PEM paths, as for the constructor: ngtcp2 loads certificates by path.
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// The engine is already serving, the name is already registered, or the certificate or key
    /// could not be loaded.
    /// </exception>
    /// <exception cref="ArgumentException">The name is blank, or no client could ask for it.</exception>
    public void AddHost(string host, string certificatePath, string keyPath)
    {
        // Before the name is judged: on a serving engine that is the reason the call is refused,
        // whatever the name looks like.
        if (_serving)
        {
            throw new InvalidOperationException(
                $"ioxide.ngtcp2: cannot add '{host}' once the engine is serving - register every host " +
                $"before CreateFactory. The handshake reads the table without a lock; to change what " +
                $"a running engine serves, use {nameof(ReplaceCertificates)}.");
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(host);
        RequireServableHost(host);

        // Under the same lock as a rotation and disposal: unsynchronised, it could append to a
        // generation a rotation on another thread is about to retire, so the host is never served,
        // or write through the handle Dispose has freed but not yet zeroed.
        lock (_rotation)
        {
            ObjectDisposedException.ThrowIf(_engine == 0, this);

            if (Ngtcp2.iq_engine_add_host(_engine, host, certificatePath, keyPath) != 0)
            {
                throw new InvalidOperationException(
                    $"ioxide.ngtcp2: could not serve '{host}' from '{certificatePath}' / '{keyPath}'.");
            }

            _hostCount++;
        }
    }

    /// <summary>
    /// Replaces every certificate this engine serves, on a running server - the default and each
    /// host. Connections already established keep the certificate they were given; the next
    /// handshake gets the new one.
    /// </summary>
    /// <param name="defaultCertificate">
    /// The certificate for a client that sends no name, or asks for one not in
    /// <paramref name="certificatesByHost"/>.
    /// </param>
    /// <param name="certificatesByHost">
    /// The certificates chosen by name. Null is accepted only while this engine serves no names;
    /// once <see cref="AddHost"/> has registered any, null is REFUSED, because replacing the whole
    /// set with one that has no table would answer every registered name with the default
    /// certificate and say nothing. Pass the names to keep them, or an empty dictionary to mean it.
    /// </param>
    /// <remarks>
    /// For renewal, pass the same paths and their new contents are read.
    ///
    /// A whole new set is built first and published with one store, so a reader sees either every
    /// old certificate or every new one, never a mixture. Nothing is published unless all of it
    /// built: a bad path or an unreadable key throws and LEAVES THE ENGINE SERVING WHAT IT WAS.
    ///
    /// Client trust anchors given as <c>clientCaPemPath</c> are read from that path again, so an
    /// edit to the CA bundle takes effect at the next renewal - revoking an issuer that way is
    /// possible, and so is widening who may connect without meaning to. A bundle that no longer
    /// loads fails the rotation like a bad certificate. Anchors given as <c>clientCaPem</c> do not
    /// move, and whether a client certificate is required never changes.
    ///
    /// The certificates it replaces are kept until the engine is disposed: a handshake may still be
    /// using them, and picotls does not refcount contexts.
    /// </remarks>
    /// <exception cref="InvalidOperationException">The certificates, or the client CA bundle they re-read, could not be loaded; the engine still serves the previous ones.</exception>
    public void ReplaceCertificates(QuicCertificate defaultCertificate,
        IReadOnlyDictionary<string, QuicCertificate>? certificatesByHost = null)
    {
        ArgumentNullException.ThrowIfNull(defaultCertificate);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultCertificate.CertificatePath);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultCertificate.KeyPath);

        // Validated before anything is allocated, so the cleanup below only ever undoes allocation.
        foreach ((string host, QuicCertificate certificate) in
                 certificatesByHost ?? (IReadOnlyDictionary<string, QuicCertificate>)new Dictionary<string, QuicCertificate>())
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(host);
            RequireServableHost(host);
            ArgumentNullException.ThrowIfNull(certificate);
            ArgumentException.ThrowIfNullOrWhiteSpace(certificate.CertificatePath);
            ArgumentException.ThrowIfNullOrWhiteSpace(certificate.KeyPath);
        }

        lock (_rotation)
        {
            ObjectDisposedException.ThrowIf(_engine == 0, this);

            // Omitting the table on an engine that answers for names is refused, because both
            // readings are plausible and one of them silently turns off SNI.
            if (certificatesByHost is null && _hostCount > 0)
            {
                throw new ArgumentNullException(nameof(certificatesByHost),
                    $"ioxide.ngtcp2: this engine serves {_hostCount} named host(s), and replacing "
                    + "certificates replaces the whole table - omitting it would leave every name "
                    + "answered by the default certificate. Pass the hosts to keep them, or an "
                    + "empty dictionary to serve only the default.");
            }

            Replace(defaultCertificate, certificatesByHost);
            _hostCount = certificatesByHost?.Count ?? 0;
        }
    }

    // The shim matches names exactly, so an entry no client can ask for would be built and never served.
    private static void RequireServableHost(string host)
    {
        string? why = host switch
        {
            _ when host.Contains('*')
                => "a wildcard is matched as text, not as a pattern - register each name the certificate covers",
            _ when System.Net.IPAddress.TryParse(host, out _)
                => "an IP address is not a legal SNI value (RFC 6066 3.1)",
            _ when !System.Text.Ascii.IsValid(host)
                => "a non-ASCII name is never sent - register it in its A-label (xn--) form",
            { Length: > 255 }
                => "a name over 255 bytes is longer than any DNS name",
            _ => null,
        };

        if (why is not null)
        {
            throw new ArgumentException($"ioxide.ngtcp2: the host '{host}' cannot be asked for by SNI: {why}.");
        }
    }

    private void Replace(QuicCertificate defaultCertificate,
        IReadOnlyDictionary<string, QuicCertificate>? certificatesByHost)
    {
        int count = certificatesByHost?.Count ?? 0;

        // Marshalled by hand: the runtime cannot pair an array with UTF-8 elements, and the shim
        // takes UTF-8 everywhere else. Freed below whatever happens - the shim copies what it keeps.
        nint[] hosts = new nint[count], certs = new nint[count], keys = new nint[count];
        int filled = 0;

        try
        {
            if (certificatesByHost is not null)
            {
                foreach ((string host, QuicCertificate certificate) in certificatesByHost)
                {
                    hosts[filled] = Marshal.StringToCoTaskMemUTF8(host);
                    certs[filled] = Marshal.StringToCoTaskMemUTF8(certificate.CertificatePath);
                    keys[filled] = Marshal.StringToCoTaskMemUTF8(certificate.KeyPath);
                    filled++;
                }
            }

            int result;

            fixed (nint* h = hosts, c = certs, k = keys)
            {
                result = Ngtcp2.iq_engine_replace_certificates(_engine,
                    defaultCertificate.CertificatePath, defaultCertificate.KeyPath, h, c, k, (nuint)filled);
            }

            if (result != 0)
            {
                throw new InvalidOperationException(
                    $"ioxide.ngtcp2: could not replace the certificates from " +
                    $"'{defaultCertificate.CertificatePath}' / '{defaultCertificate.KeyPath}'" +
                    (_clientCaPemPath is not null ? $" with the client CA re-read from '{_clientCaPemPath}'" : "") +
                    ". The engine still serves what it had.");
            }
        }
        finally
        {
            for (int i = 0; i < filled; i++)
            {
                Marshal.FreeCoTaskMem(hosts[i]);
                Marshal.FreeCoTaskMem(certs[i]);
                Marshal.FreeCoTaskMem(keys[i]);
            }
        }
    }

    // TLS wire format: each entry length-prefixed (one byte), concatenated.
    private static byte[] AlpnWire(string[]? alpn)
    {
        if (alpn is null || alpn.Length == 0)
        {
            return [];
        }

        var wire = new List<byte>();
        foreach (string proto in alpn)
        {
            byte[] bytes = System.Text.Encoding.ASCII.GetBytes(proto);
            if (bytes.Length is 0 or > 255)
            {
                throw new ArgumentException($"invalid ALPN token '{proto}'", nameof(alpn));
            }
            // Encoding.ASCII sends '?' for anything else, so the token would admit a protocol nobody configured.
            if (!System.Text.Ascii.IsValid(proto))
            {
                throw new ArgumentException($"ALPN token '{proto}' must be ASCII", nameof(alpn));
            }
            wire.Add((byte)bytes.Length);
            wire.AddRange(bytes);
        }
        return wire.ToArray();
    }

    /// <summary>Factory for the plain engine connection - the delegate-handler model needs no subclass.</summary>
    public QuicConnectionFactory CreateFactory() => CreateFactory(_ => new QuicEngineConnection(this));

    /// <summary>
    /// Wrap a user connection constructor into the reactor's factory contract: on a new handshake,
    /// construct the connection, run the ngtcp2 accept + validation, and either adopt it (registering
    /// the server-minted CID) or drop the packet.
    /// </summary>
    public QuicConnectionFactory CreateFactory(Func<Reactor, QuicEngineConnection> create)
    {
        // From here the SNI table can be read by any reactor a handshake lands on, so it is closed
        // to further writes. See AddHost.
        _serving = true;

        return (Reactor reactor, in UdpDatagram datagram, in QuicCid dcid) =>
        {
            ReactorHandshakes handshakes = _handshakes.GetValue(reactor, static _ => new ReactorHandshakes());

            // Checked before the connection is built, which costs ~75 KB whether or not the packet is refused.
            if (!StartsConnection(reactor, in datagram, in dcid, handshakes))
            {
                return null;
            }

            QuicEngineConnection conn = create(reactor);

            // The transport fills the base Reactor/SocketFd/PeerAddr *after* the factory returns;
            // TryAccept captures what iq_accept needs now (reactor for callbacks, peer addr from the
            // datagram itself).
            Span<byte> scid = stackalloc byte[(int)CidLength];
            if (!conn.TryAccept(_engine, reactor, in datagram, handshakes, scid))
            {
                return null;   // not a valid Initial - drop
            }

            // Route the engine's own SCID to this connection; the transport also records the client
            // DCID that arrived, so both reach us until the handshake retires the bootstrap route.
            reactor.QuicRegisterCid(conn, new QuicCid(scid));
            return conn;
        };
    }

    // A client that has to prove its address, or that failed to, is answered here and has no connection.
    private bool StartsConnection(Reactor reactor, in UdpDatagram datagram, in QuicCid dcid, ReactorHandshakes handshakes)
    {
        Span<byte> answer = stackalloc byte[Ngtcp2.InitialAnswerLength];
        int length = CheckInitial(reactor, datagram.Payload, datagram.PeerAddr, datagram.PeerAddrLen,
            requireToken: handshakes.Open >= OpenHandshakesBeforeRetry || dcid.Equals(handshakes.AskedOutOfOrder), answer);

        if (length > 0)
        {
            // Not from the arrival socket once there is a choice: it can be a pin, which its connection closes.
            int socketFd = handshakes.ServingFd >= 0 ? handshakes.ServingFd : datagram.SocketFd;
            reactor.UdpSendTo(socketFd, datagram.PeerAddr, datagram.PeerAddrLen, answer[..length]);
        }

        return length == 0;
    }

    /// <inheritdoc cref="Ngtcp2.iq_check_initial"/>
    internal int CheckInitial(Reactor reactor, ReadOnlySpan<byte> payload, nint peerAddr, int peerAddrLen,
        bool requireToken, Span<byte> answer)
    {
        fixed (byte* pkt = payload)
        fixed (byte* dest = answer)
        {
            return (int)Ngtcp2.iq_check_initial(_engine, (void*)peerAddr, (nuint)peerAddrLen,
                pkt, (nuint)payload.Length, requireToken ? 1 : 0,
                (uint)reactor.ShardIndex, (uint)reactor.ShardCount, QuicEngineConnection.NowNs(),
                dest, (nuint)answer.Length);
        }
    }

    /// <summary>Version of the bundled ngtcp2 - also proves the native bundle loads.</summary>
    public static string NativeVersion() => Marshal.PtrToStringUTF8(Ngtcp2.iq_version()) ?? "unknown";

    public void Dispose()
    {
        // Under the same lock a rotation takes: disposing frees every generation, and a rotation
        // in flight is reading and building from them. The engine must still outlive its connections.
        lock (_rotation)
        {
            if (_engine != 0)
            {
                Ngtcp2.iq_engine_free(_engine);
                _engine = 0;
            }
        }
    }
}
