using System.IO.Pipelines;

namespace ioxide.tls;

/// <summary>
/// A duplex pipe over a TLS connection, for the frameworks that serve from <see cref="IDuplexPipe"/>
/// rather than from the raw ring.
///
/// This composes rather than implements. Each direction has exactly two possible halves, and which
/// one applies is not a choice the caller makes - it is what the handshake actually achieved:
///
/// <code>
///                  kTLS (opt-in)                   BoringSSL (default)
///   read     TcpConnectionPipeReader         TlsDecryptingPipeReader
///   write    TcpConnectionPipeWriter         TlsEncryptingPipeWriter
///
/// The kTLS column is the plaintext connection's own reader and writer, reused unchanged: with the
/// kernel doing the crypto there is nothing for a TLS-specific half to do. The BoringSSL column is
/// the pair that has to exist - one decrypts into a Pipe it owns, the other encrypts before the
/// bytes reach the slab.
/// </code>
///
/// <see cref="TlsOptions.KernelRx"/> and <see cref="TlsOptions.KernelTx"/> express intent;
/// <see cref="TlsService"/> decides per connection at the handoff, because intent is not always
/// achievable - a connection whose records keep arriving cut past the handoff's bound never hands
/// off to kTLS RX, and keeps the userspace reader, and one whose peer's FIN came in with its
/// handshake keeps BoringSSL both ways. <see cref="TlsSession"/> then reports the OUTCOME, which
/// is what this reads.
/// </summary>
/// <remarks>
/// Usable from any thread: disposal from another runs on the connection's reactor, and so do reads and flushes where
/// BoringSSL decrypts and encrypts; under kTLS receive a read from another thread waits there, and only its completion
/// runs on the reactor. Under kTLS transmit the writer is the connection's own, whose flushes are sent from any thread,
/// also while the connection moves (<see cref="TcpOptions.Rebalance"/>).
/// </remarks>
public sealed class TlsConnectionDualPipe : IDuplexPipe, IAsyncDisposable
{
    private readonly TcpConnection _conn;
    private readonly TlsSession _tls;
    private readonly bool _ownsSession;

    private readonly TlsDecryptingPipeReader? _decrypting;   // only when BoringSSL decrypts
    private readonly PipeWriter _writer;

    /// <summary>
    /// Wrap a connection whose TLS handshake has already completed (see
    /// <see cref="TlsService.AcceptAsync"/>).
    /// </summary>
    /// <param name="connection">The accepted connection, post-handshake.</param>
    /// <param name="session">The session that handshake produced.</param>
    /// <param name="ownsSession">
    /// When true (the default) disposing this also disposes <paramref name="session"/>, which is
    /// what sends the closing close_notify.
    /// </param>
    public TlsConnectionDualPipe(TcpConnection connection, TlsSession session, bool ownsSession = true)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(session);

        _conn = connection;
        _tls = session;
        _ownsSession = ownsSession;

        if (session.KernelRx)
        {
            // The kernel decrypted, so plaintext is in ring memory and the ordinary zero-copy
            // reader serves it. The one thing it cannot know about is plaintext the HANDSHAKE
            // decrypted - that lives in the session, and for h2 it is the connection preface.
            Input = new TlsProloguePipeReader(new TcpConnectionPipeReader(connection),
                session.DrainPlaintext());
        }
        else
        {
            _decrypting = new TlsDecryptingPipeReader(connection, session);
            Input = _decrypting;
        }

        // Default is BoringSSL: encrypt before the bytes reach the slab. With kTLS opted in the
        // kernel makes the records instead, so the plaintext connection's own writer is enough.
        _writer = session.KernelTx
            ? new TcpConnectionPipeWriter(connection)
            : new TlsEncryptingPipeWriter(connection, session);
    }

    /// <summary>Decrypted request bytes.</summary>
    public PipeReader Input { get; }

    /// <summary>Response bytes. Plaintext under kTLS TX; encrypted here otherwise.</summary>
    public PipeWriter Output => _writer;

    /// <summary>The connection this is a pipe over.</summary>
    public TcpConnection Connection => _conn;

    /// <summary>
    /// Whether the connection is still in the life this pipe was made for. Connections are pooled: once this is
    /// false, the connection has ended and may already be serving another client.
    /// </summary>
    public bool IsValid() => _tls.IsCurrentLife;

    /// <summary>
    /// Ends the write side as TLS asks (RFC 8446 6.1): a close_notify, then the FIN, behind everything written before.
    /// The read side stays open, and nothing may be written after it. Disposing the pipe sends no second close_notify.
    /// </summary>
    /// <remarks>
    /// Call it on the connection's reactor once the pipe's last flush has completed; under kTLS transmit a flush still in
    /// flight is waited for. It never blocks the reactor, and the record goes out whole, after everything sent before it:
    /// <list type="bullet">
    /// <item>With BoringSSL the record goes into the connection's slab, behind anything still staged, and the connection's
    /// own send carries it out. The FIN waits for that send.</item>
    /// <item>Under kTLS transmit the kernel makes the record: the alert is sent on the ring, a SENDMSG whose cmsg gives its
    /// record type, once the connection's flush is idle, and the FIN follows its completion.</item>
    /// </list>
    /// A connection the reactor has torn down sends nothing. A second call does nothing.
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// Called off the connection's reactor, or, with BoringSSL, while a flush is in flight.
    /// </exception>
    public void ShutdownWrite()
    {
        if (!_conn.Reactor.OnReactorThread)
        {
            throw new InvalidOperationException("ShutdownWrite runs on the connection's reactor.");
        }

        if (_tls.CloseNotifyQueued)
        {
            return;
        }

        if (_tls.KernelTx)
        {
            _tls.CloseNotifyQueued = true;
            _conn.ShutdownWriteAfterCloseNotify();
            return;
        }

        if (_conn.FlushOutstanding)
        {
            throw new InvalidOperationException("ShutdownWrite while a flush is in flight: call it once the last flush has completed.");
        }

        _tls.CloseNotifyQueued = true;
        ((TlsEncryptingPipeWriter)_writer).EncryptStaged();
        _tls.StageCloseNotify(_conn);
        _conn.FlushThenShutdownWrite();
    }

    public async ValueTask DisposeAsync()
    {
        // The session and the reader are the reactor's: freeing them under its SSL_write is a use after free.
        try
        {
            await new ReactorSwitch(_conn.RingHost);   // where the connection is by then
        }
        catch (ObjectDisposedException)
        {
            // The reactor has stopped, so nothing races the disposal: it goes on here.
        }

        // Write side first, while the connection still sends: Complete() commits any advanced-but-
        // unflushed plaintext into the slab, and the flush carries it out. The read side's disposal
        // marks the connection closed when a read was left parked on a quiet peer (nothing else
        // would release it), and after that a flush is a no-op - so this order is load-bearing.
        //
        // FlushIfIdleAsync rather than FlushAsync, because this flush is the connection's, not the
        // application's. A handler that left a flush in flight - wrote, stopped waiting on a peer
        // that was not draining, and tore down - met the one-flush-at-a-time guard here and had
        // the InvalidOperationException come out of its teardown as a faulted connection handler
        // (#234). There is nothing to carry out in that state anyway: the in-flight send owns the
        // whole slab, and the write guards have refused everything since it armed.
        try
        {
            _writer.Complete();
            await _conn.FlushIfIdleAsync();
        }
        finally
        {
            // Releasing the connection is not conditional on the write side having gone well. It
            // used to be: a decrypt fault leaves the session unable to encrypt, Complete threw from
            // the first line, and everything below - the reader, the session, the fd - was skipped.
            if (_decrypting is not null)
            {
                await _decrypting.DisposeAsync();
            }
            else
            {
                Input.Complete();
            }

            if (_ownsSession)
            {
                _tls.Dispose();   // sends close_notify when the peer has not already closed, both modes
            }
        }
    }
}
