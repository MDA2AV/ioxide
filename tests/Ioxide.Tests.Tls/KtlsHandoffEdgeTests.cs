using System.Buffers;
using System.Diagnostics;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Text;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// The kTLS handoff at its edges: a peer whose FIN is already in when the handshake ends, where the handshake deadline
/// stops and the receive handoff's own bound starts, a peer whose records keep arriving cut past the bytes that handoff
/// waits for, and one whose records arrive cut and slowly, for longer than the handshake deadline.
/// </summary>
internal static class KtlsHandoffEdgeTests
{
    public static void Register(Runner runner, bool ktls)
    {
        (string Name, bool Tx, bool Rx)[] modes =
        [
            ("BoringSSL", false, false),
            ("kTLS TX", true, false),
            ("kTLS TX and RX", true, true),
        ];

        foreach ((string mode, bool tx, bool rx) in modes)
        {
            // The client's Finished, its request and its FIN arrive together, so the socket is in CLOSE_WAIT when the
            // handshake ends, and net/tls refuses TCP_ULP on a socket that has left ESTABLISHED (tls_init: -ENOTCONN). The
            // kTLS rows keep BoringSSL both ways, as the BoringSSL row does, and answer: the write side is still open.
            // Through the pipe and through the raw session, which each take their writer from what the session reports.
            foreach (LineEchoHandlers.Path path in new[] { LineEchoHandlers.Path.Pipe, LineEchoHandlers.Path.Raw })
            {
                string via = path == LineEchoHandlers.Path.Pipe ? "pipe" : "raw session";
                runner.Test($"tls half-close ({mode}, {via}): a client that sends its request and half-closes with its Finished is still answered", () =>
                {
                    var log = new ServerLog();
                    int port = Start(log, path, tx, rx);

                    string answer = FinishAndClose(port, "half-closed");

                    // The server side first, so a failure says which end broke.
                    string? accepted = log.WaitFor("accepted");
                    Assert.True(accepted is not null,
                        "the server never finished the handshake of a client that only half-closed (its write side, "
                        + $"after sending everything): {string.Join(" | ", log.Real)}");
                    Assert.True(answer == "ack:half-closed",
                        $"the client half-closed after its request and was not answered: got '{answer}' ({log})");
                    Assert.True(accepted!.Contains("kernelTx=False kernelRx=False", StringComparison.Ordinal),
                        $"the session does not report BoringSSL in both directions: {accepted}");
                }, skip: tx && !ktls);
            }

            // The same with no request: a client that handshakes and closes at once, as a probe does. Its handler is
            // handed the connection and reads the end, rather than seeing a handshake failure.
            runner.Test($"tls close ({mode}): a client that closes right after its Finished reaches its handler, which reads the end", () =>
            {
                var log = new ServerLog();
                int port = Start(log, LineEchoHandlers.Path.Pipe, tx, rx);

                FinishAndClose(port, line: null);

                Assert.True(log.WaitFor("eof") is not null,
                    $"the handler never read the end of a client that closed after its handshake: {string.Join(" | ", log.Real)}");
            }, skip: tx && !ktls);
        }

        // The handshake deadline settles when SSL_accept completes, not before: a client that holds back its Finished
        // has not finished, and is cut at the deadline, under kTLS as without it, even though it sent everything else.
        foreach ((string mode, bool tx, bool rx) in new[] { modes[0], modes[2] })
        {
            runner.Test($"handshake timeout ({mode}): a client that holds back its Finished is still cut at the deadline", () =>
            {
                var log = new ServerLog();
                int port = Start(log, LineEchoHandlers.Path.Pipe, tx, rx, handshakeTimeoutMs: 1_000);

                using var tcp = new TcpClient { NoDelay = true };
                tcp.Connect("127.0.0.1", port);
                var held = new HoldingStream(tcp.GetStream());
                using var ssl = new SslStream(held, leaveInnerStreamOpen: true, (_, _, _, _) => true);
                ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
                {
                    TargetHost = "localhost",
                    EnabledSslProtocols = SslProtocols.Tls13,
                });
                var clock = Stopwatch.StartNew();

                bool closed = ReadsToEnd(tcp, 8_000);
                long elapsed = clock.ElapsedMilliseconds;

                Assert.True(closed, $"the server kept a handshake without its Finished open for {elapsed} ms past a 1000 ms deadline");
                Assert.True(elapsed < 1_000 + 2_500, $"the server took {elapsed} ms to give up, past its 1000 ms deadline");
                Assert.True(log.WaitFor("accepted", 0) is null, $"the server took a handshake that never finished: {log}");
            }, skip: tx && !ktls);
        }

        // The other side of that line: once the handshake is done the deadline has no say, and the receive handoff waits
        // for a cut record's rest under its own bound (TlsService.MaxHandoffWaitMs). A client whose request stops halfway
        // through its record for longer than both is handed to its handler when the handoff gives up, with the kernel
        // sending and BoringSSL receiving, and answered once the rest comes.
        runner.Test("ktls rx: a record cut by a pause longer than the handshake deadline is waited for by the handler on BoringSSL, not by the handoff", () =>
        {
            var log = new ServerLog();
            int port = Start(log, LineEchoHandlers.Path.Pipe, tx: true, rx: true, handshakeTimeoutMs: 1_000);

            // One whole exchange first, so the reactor's first handshake is not also the JIT's.
            Assert.True(Converse(port, "warm") == "ack:warm", $"the warm-up exchange failed: {log}");

            (string answer, string? acceptedBeforeRest) = PauseInsideRecord(port, "paused", pauseMs: 2_500, log);

            Assert.True(acceptedBeforeRest is not null,
                "2500 ms into a pause inside its first record, the connection still was not its handler's: the handoff "
                + $"held it, or the handshake deadline cut it: {string.Join(" | ", log.Real)}");
            Assert.True(acceptedBeforeRest!.Contains("kernelTx=True kernelRx=False", StringComparison.Ordinal),
                $"the connection did not end up with the kernel sending and BoringSSL receiving: {acceptedBeforeRest}");
            Assert.True(answer == "ack:paused", $"the request was not answered once the rest of its record came: got '{answer}' ({log})");
        }, skip: !ktls);

        // The receive-handoff tests below upload in pieces of 3000 bytes: one segment and one receive buffer each, so a
        // turn ends where a piece ends - inside a 16 KiB record, with the rest not yet sent. (A larger piece arrives in
        // two segments, and the turn that ends between them finds the record's rest waiting in the socket and hands
        // off, as TlsService means it to.)
        runner.Test("ktls rx: records that keep arriving cut, past the handoff's bound, stay with BoringSSL and arrive whole", () =>
        {
            // The receive handoff waits for a cut record's rest, and gives up past MaxHandoffBytes (1 MiB), or past
            // MaxHandoffWaitMs: the connection keeps the userspace reader, with a partial record left in the read BIO and
            // what was held decrypted for DrainPlaintext. Nothing else exercises the bytes: every other kTLS RX test hands
            // off or meets the time first. A piece a millisecond puts the MiB in well before the second.
            if (!ktls)
            {
                throw new SkipException("kTLS is not available");
            }

            (string cert, string key) = TestCert.Ensure();
            var options = new TlsOptions
            {
                CertificatePath = cert,
                KeyPath = key,
                KernelTx = true,
                KernelRx = true,
                HandshakeTimeoutMs = 120_000,   // out of the way
            };

            var results = new System.Collections.Concurrent.BlockingCollection<Upload>();
            int port = TestServer.Start(HashUpload(results), r => TlsService.Start(r, options));

            // A small upload first, the same way, so the reactor's first pass through the handoff is not also the
            // JIT's: a turn that takes longer than the client's pause finds the cut record's rest waiting, and hands off.
            UploadPaced(port, 48 * 1024, results, out SslStream? warm, pauseMs: 1);
            warm?.Dispose();

            Upload upload = UploadPaced(port, 1_200_000, results, out SslStream? ssl, pauseMs: 1);
            using (ssl)
            {
                if (upload.KernelRx)
                {
                    throw new SkipException($"the handoff found a record boundary on this run, so the bound was never reached ({upload.Prologue} B decrypted in the handshake)");
                }

                // The bound counts ciphertext, records and all, so the plaintext behind it is a record or so short of it.
                // Short of that by more, the handoff's time ran out first: this run sent slower than a MiB a second.
                if (upload.Prologue <= 1024 * 1024 - 32 * 1024)
                {
                    throw new SkipException($"the handoff's time ran out before its bytes on this run ({upload.Prologue} B decrypted in the handshake)");
                }

                // The connection carries on, on BoringSSL, with what was left in the read BIO in front of what comes next.
                ssl!.Write("tail\n"u8);
                var reply = new byte[64];
                int n = ssl.Read(reply, 0, reply.Length);
                Assert.True(Encoding.ASCII.GetString(reply, 0, n) == "done",
                    $"no answer after the upload: '{Encoding.ASCII.GetString(reply, 0, n)}'");
            }
        });

        // A client whose upload starts with its Finished, cut inside a record turn after turn because it is slow, not
        // stalled: it is sending all the time. The handshake deadline used to run on through the handoff's wait and close
        // it mid-upload, long after its handshake; now the handoff gives up at its own bound and the upload goes on
        // through BoringSSL.
        void Slow(int handshakeTimeoutMs)
        {
            (string cert, string key) = TestCert.Ensure();
            var options = new TlsOptions
            {
                CertificatePath = cert,
                KeyPath = key,
                KernelTx = true,
                KernelRx = true,
                HandshakeTimeoutMs = handshakeTimeoutMs,
            };

            var results = new System.Collections.Concurrent.BlockingCollection<Upload>();
            var failures = new System.Collections.Concurrent.ConcurrentQueue<string>();
            int port = TestServer.Start(HashUpload(results, failures), r => TlsService.Start(r, options));

            UploadPaced(port, 48 * 1024, results, out SslStream? warm);
            warm?.Dispose();

            // 3000 bytes every 15 ms is some 200 KB/s: 600 KB take three seconds, past a 2 s deadline and short of the
            // 1 MiB bound.
            try
            {
                Upload upload = UploadPaced(port, 600_000, results, out SslStream? ssl);
                ssl?.Dispose();
                Assert.True(upload.Bytes == 600_000, $"cut: the server read {upload.Bytes} of 600000 bytes");
            }
            catch (Exception e) when (e is IOException
                                      || e.Message.Contains("never read the whole upload", StringComparison.Ordinal)
                                      || e.Message.StartsWith("expected [", StringComparison.Ordinal))
            {
                // The connection went away under the upload, or the server read less than was sent. An upload that
                // arrived altered is not this and fails as itself.
                string server = string.Join(" | ", failures.Where(f => !f.Contains("during TLS handshake", StringComparison.Ordinal)));
                throw new Exception($"cut: the upload did not get through ({e.Message}); the server's AcceptAsync: {server}", e);
            }
        }

        runner.Test("ktls rx: control - the same slow upload gets through with the handshake timeout out of its way",
            () => Slow(120_000), skip: !ktls);

        runner.Test("ktls rx: a slow upload that starts with the client's Finished is not cut by the handshake timeout while the handoff waits",
            () => Slow(2_000), skip: !ktls);
    }

    private static int Start(ServerLog log, LineEchoHandlers.Path path, bool tx, bool rx, int handshakeTimeoutMs = 10_000)
    {
        (string cert, string key) = TestCert.Ensure();
        var options = new TlsOptions
        {
            CertificatePath = cert,
            KeyPath = key,
            KernelTx = tx,
            KernelRx = rx,
            HandshakeTimeoutMs = handshakeTimeoutMs,
        };
        return TestServer.Start(LineEchoHandlers.Create(path, log), r => TlsService.Start(r, options));
    }

    /// <summary>
    /// Handshakes with the client's second flight held back, then sends it, the request (when there is one) and the FIN
    /// in ONE segment (TCP_CORK holds the data until the FIN is tacked onto it), so the server's TCP stack has the FIN
    /// before its reactor sees the Finished. Returns the line the server answered with, or what the client saw instead.
    /// </summary>
    private static string FinishAndClose(int port, string? line)
    {
        using var tcp = new TcpClient();
        tcp.NoDelay = true;
        tcp.Connect("127.0.0.1", port);
        tcp.ReceiveTimeout = 8_000;

        var held = new HoldingStream(tcp.GetStream());
        using var ssl = new SslStream(held, leaveInnerStreamOpen: true, (_, _, _, _) => true);
        ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            EnabledSslProtocols = SslProtocols.Tls13,
        });

        if (line is not null)
        {
            ssl.Write(Encoding.ASCII.GetBytes(line + "\n"));
            ssl.Flush();
        }

        const int IPPROTO_TCP = 6, TCP_CORK = 3;
        tcp.Client.SetRawSocketOption(IPPROTO_TCP, TCP_CORK, BitConverter.GetBytes(1));
        held.Release();
        tcp.Client.Shutdown(SocketShutdown.Send);

        return ReadLine(ssl);
    }

    /// <summary>One line there and its answer back, on a connection of its own.</summary>
    private static string Converse(int port, string line)
    {
        using var tcp = new TcpClient { NoDelay = true };
        tcp.Connect("127.0.0.1", port);
        tcp.ReceiveTimeout = 8_000;

        using var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: true, (_, _, _, _) => true);
        ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            EnabledSslProtocols = SslProtocols.Tls13,
        });
        ssl.Write(Encoding.ASCII.GetBytes(line + "\n"));
        ssl.Flush();
        return ReadLine(ssl);
    }

    /// <summary>
    /// Sends the client's Finished with the first half of the record carrying <paramref name="line"/>, waits
    /// <paramref name="pauseMs"/>, notes whether the server's handler had this connection by then, sends the record's
    /// rest and reads the answer.
    /// </summary>
    private static (string Answer, string? AcceptedBeforeRest) PauseInsideRecord(int port, string line, int pauseMs, ServerLog log)
    {
        int earlier = Accepted(log).Count;   // the log is the server's, and earlier connections are in it

        using var tcp = new TcpClient { NoDelay = true };
        tcp.Connect("127.0.0.1", port);
        tcp.ReceiveTimeout = 8_000;

        var held = new HoldingStream(tcp.GetStream());
        using var ssl = new SslStream(held, leaveInnerStreamOpen: true, (_, _, _, _) => true);
        ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            EnabledSslProtocols = SslProtocols.Tls13,
        });

        int finished = held.HeldBytes;
        ssl.Write(Encoding.ASCII.GetBytes(line + "\n"));
        ssl.Flush();
        int record = held.HeldBytes - finished;

        held.ReleasePart(finished + record / 2);
        Thread.Sleep(pauseMs);
        string? accepted = Accepted(log).Skip(earlier).FirstOrDefault();
        held.Release();

        return (ReadLine(ssl), accepted);
    }

    private static List<string> Accepted(ServerLog log)
        => [.. log.Entries.Where(e => e.StartsWith("accepted", StringComparison.Ordinal))];

    // The next line the server sent, or what the client saw instead.
    private static string ReadLine(SslStream ssl)
    {
        try
        {
            var answer = new StringBuilder();
            var one = new byte[1];
            while (ssl.Read(one, 0, 1) == 1)
            {
                if (one[0] == (byte)'\n')
                {
                    return answer.ToString();
                }
                answer.Append((char)one[0]);
            }
            return answer.Length == 0 ? "<clean end, nothing>" : answer.ToString();
        }
        catch (Exception e)
        {
            return $"<{e.GetType().Name}: {e.Message}>";
        }
    }

    // Reads the raw socket until the server closes it: true then, false when nothing ended it within the time.
    private static bool ReadsToEnd(TcpClient tcp, int timeoutMs)
    {
        tcp.ReceiveTimeout = timeoutMs;
        var buffer = new byte[4096];
        try
        {
            while (tcp.GetStream().Read(buffer, 0, buffer.Length) > 0)
            {
            }
            return true;
        }
        catch (IOException e) when (e.InnerException is SocketException { SocketErrorCode: SocketError.TimedOut })
        {
            return false;
        }
        catch (IOException)
        {
            return true;   // a reset is the server giving up too
        }
    }

    private sealed record Upload(bool KernelRx, long Bytes, string Hash, int Prologue = 0);

    /// <summary>
    /// One connection: the client's Finished held back and sent in front of an upload of <paramref name="size"/> bytes
    /// (an 8-byte length, then random bytes), in pieces of 3000 bytes with a pause after each - so the turn that
    /// finishes the handshake already ends inside a 16 KiB record, as does every one after it, and the rest is not in
    /// the socket yet when the server looks for it. Asserts the upload arrived whole and hands back the stream, open.
    /// </summary>
    private static Upload UploadPaced(int port, int size, System.Collections.Concurrent.BlockingCollection<Upload> results,
        out SslStream? open, int pauseMs = 15)
    {
        byte[] payload = new byte[size];
        new Random(size).NextBytes(payload);
        string expected = Convert.ToHexString(SHA256.HashData(payload));

        var tcp = new TcpClient { NoDelay = true };
        tcp.Connect("127.0.0.1", port);
        tcp.ReceiveTimeout = 30_000;

        var held = new HoldingStream(tcp.GetStream());
        var ssl = new SslStream(held, leaveInnerStreamOpen: false, (_, _, _, _) => true);
        ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            EnabledSslProtocols = SslProtocols.Tls13,
        });

        ssl.Write(BitConverter.GetBytes((long)size));
        ssl.Write(payload);
        ssl.Flush();
        held.Release(chunk: 3_000, pauseMs: pauseMs);

        Assert.True(results.TryTake(out Upload? upload, TimeSpan.FromSeconds(60)), "the server never read the whole upload");
        Assert.Equal((long)size, upload!.Bytes);
        Assert.True(upload.Hash == expected, $"the {size}-byte upload arrived altered (kernelRx={upload.KernelRx})");

        open = ssl;
        return upload;
    }

    // Reads a length-prefixed upload through the pipe, hashing it, reports it, then answers "done" to the line after it.
    private static Func<Reactor, TcpConnection, Task> HashUpload(System.Collections.Concurrent.BlockingCollection<Upload> results,
        System.Collections.Concurrent.ConcurrentQueue<string>? failures = null)
        => async (reactor, connection) =>
        {
            TlsSession? session = null;
            TlsConnectionDualPipe? pipe = null;
            try
            {
                try
                {
                    session = await reactor.GetService<TlsService>().AcceptAsync(connection);
                }
                catch (IOException e)
                {
                    failures?.Enqueue(e.Message);   // the harness's liveness probe hangs up mid-handshake, too
                    return;
                }
                int prologue = session.DrainPlaintext().Length;
                pipe = new TlsConnectionDualPipe(connection, session);

                long total = -1;
                long bytes = 0;
                using var sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
                while (total < 0 || bytes < total)
                {
                    System.IO.Pipelines.ReadResult read = await pipe.Input.ReadAsync();
                    ReadOnlySequence<byte> buffer = read.Buffer;
                    if (total < 0)
                    {
                        if (buffer.Length < 8)
                        {
                            pipe.Input.AdvanceTo(buffer.Start, buffer.End);
                            if (read.IsCompleted)
                            {
                                break;
                            }
                            continue;
                        }
                        byte[] prefix = buffer.Slice(0, 8).ToArray();
                        total = BitConverter.ToInt64(prefix);
                        buffer = buffer.Slice(8);
                    }

                    long take = Math.Min(buffer.Length, total - bytes);
                    foreach (ReadOnlyMemory<byte> segment in buffer.Slice(0, take))
                    {
                        sha.AppendData(segment.Span);
                    }
                    bytes += take;
                    pipe.Input.AdvanceTo(buffer.GetPosition(take));
                    if (read.IsCompleted)
                    {
                        break;
                    }
                }

                results.Add(new Upload(session.KernelRx, bytes, Convert.ToHexString(sha.GetHashAndReset()), prologue));

                // The line after the upload, on whichever reader the connection ended up with.
                while (true)
                {
                    System.IO.Pipelines.ReadResult read = await pipe.Input.ReadAsync();
                    bool line = read.Buffer.PositionOf((byte)'\n') is not null;
                    pipe.Input.AdvanceTo(read.Buffer.End);
                    if (line)
                    {
                        pipe.Output.Write("done"u8);
                        await pipe.Output.FlushAsync();
                        break;
                    }
                    if (read.IsCompleted)
                    {
                        break;
                    }
                }
            }
            catch (Exception e)
            {
                results.Add(new Upload(false, -1, "fault: " + e.Message));
            }
            finally
            {
                if (pipe is not null)
                {
                    await pipe.DisposeAsync();
                }
                else
                {
                    session?.Dispose();
                }
                connection.DecRef();
            }
        };

    /// <summary>Passes the first write (the ClientHello) through and holds every later one until it is released.</summary>
    private sealed class HoldingStream(Stream inner) : Stream
    {
        private readonly MemoryStream _held = new();
        private int _writes;
        private bool _released;

        public int HeldBytes => (int)_held.Length;

        /// <summary>Sends what is held: in one write, or in <paramref name="chunk"/>-byte writes with a pause after each.</summary>
        public void Release(int chunk = int.MaxValue, int pauseMs = 0)
        {
            byte[] all = _held.ToArray();
            for (int i = 0; i < all.Length; i += chunk)
            {
                inner.Write(all, i, Math.Min(chunk, all.Length - i));
                inner.Flush();
                if (pauseMs > 0)
                {
                    Thread.Sleep(pauseMs);
                }
            }
            _released = true;
        }

        /// <summary>Sends the first <paramref name="count"/> bytes held and keeps holding the rest.</summary>
        public void ReleasePart(int count)
        {
            byte[] all = _held.ToArray();
            inner.Write(all, 0, count);
            inner.Flush();
            _held.SetLength(0);
            _held.Write(all, count, all.Length - count);
        }

        public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            if (_released || _writes++ == 0)
            {
                inner.Write(buffer);
                return;
            }
            _held.Write(buffer);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken token)
        {
            Write(buffer.AsSpan(offset, count));
            return Task.CompletedTask;
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken token = default)
        {
            Write(buffer.Span);
            return ValueTask.CompletedTask;
        }

        public override void Flush()
        {
            if (_released || _held.Length == 0)
            {
                inner.Flush();
            }
        }

        public override Task FlushAsync(CancellationToken token)
        {
            Flush();
            return Task.CompletedTask;
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                inner.Dispose();
            }
            base.Dispose(disposing);
        }

        public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);
        public override int Read(Span<byte> buffer) => inner.Read(buffer);
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken token = default) => inner.ReadAsync(buffer, token);
        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken token) => inner.ReadAsync(buffer, offset, count, token);
        public override bool CanRead => true;
        public override bool CanWrite => true;
        public override bool CanSeek => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
    }
}
