using System.Buffers;
using System.IO.Pipelines;
using ioxide;
using ioxide.tls;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// What <see cref="TlsSession.Decrypt"/> does when the stream is not merely incomplete but wrong.
///
/// This is the raw path - the one GenHTTP's engine and every hand-written handler already
/// use - so the behaviour asserted here is what every existing caller gets, with no
/// adoption of anything new required.
/// </summary>
internal static class DecryptFaultTests
{
    public static void Register(Runner runner, bool ktls)
    {
        runner.Test("tls: a corrupt record faults the decrypt instead of looking incomplete", () =>
        {
            // Every non-ZERO_RETURN result used to be treated as "record incomplete, wait for more
            // bytes", so SSL_ERROR_SSL - a bad MAC, a malformed record - was indistinguishable from
            // a connection that had simply gone quiet. A handler would then wait forever on a
            // stream that was never going to recover, and a read on the pipe would never complete.
            (string certPath, string keyPath) = TestCert.Ensure();
            var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath };

            var reported = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            int port = TestServer.Start(DecryptingHandler(reported), r => TlsService.Start(r, options));

            Client.SendTlsGarbageAfterHandshake(port);

            Assert.True(reported.Task.Wait(TimeSpan.FromSeconds(10)),
                "the handler should have observed something within 10 s");

            // Assert on WHAT happened. The harness probes the port with a raw TCP connection to
            // learn the server is listening, and that connection fails the handshake - so "an
            // exception reached the handler" is true before this test sends anything at all.
            string outcome = reported.Task.Result;
            Assert.True(outcome.Contains("TLS decrypt failed"),
                $"expected the decrypt to fault, got: {outcome}");
        });

        // A close_notify says the server's stream ended as it meant to. After a record of the client's failed to decrypt,
        // BoringSSL sends its fatal alert instead, and kTLS receive ends the connection with neither; under kTLS send, whose
        // alert BoringSSL made with keys the kernel doesn't have, the FIN goes alone.
        foreach ((string mode, bool tx, bool rx) in new[] { ("BoringSSL", false, false), ("kTLS send", true, false), ("kTLS both ways", true, true) })
        {
            bool kernelTx = tx, kernelRx = rx;
            runner.Test($"tls ({mode}): after a record of the client's fails to decrypt, the TLS pipe disposed sends no close_notify", () =>
            {
                (string server, bool closeNotify, int sslError, string? reason, _) = FaultThenDispose(kernelTx, kernelRx, End.Clean);
                Assert.True(server.StartsWith("read ended", StringComparison.Ordinal), $"the server's read never ended: {server}");
                Assert.True(!closeNotify, $"a close_notify after the client's record failed to decrypt ({server})");
                Assert.True(sslError != 0, "the client's read never ended");
                if (!kernelTx)
                {
                    AssertAlert(reason, sslError);
                }
            }, skip: tx && !ktls);

            runner.Test($"tls ({mode}): a record that fails to decrypt, sent with the client's Finished, gets BoringSSL's fatal alert before the handshake fails", () =>
            {
                (string server, int sslError, string? reason) = FaultWithFinished(kernelTx, kernelRx);
                Assert.True(server.StartsWith("handshake failed: TLS decrypt failed", StringComparison.Ordinal), $"not the record's fault: {server}");
                AssertAlert(reason, sslError);
            }, skip: tx && !ktls);

            // The kernel's TLS attach takes zero-copy from the socket before the drain, so the alert has to go as a plain
            // send: a SEND_ZC there fails with EOPNOTSUPP and the client gets no alert.
            runner.Test($"tls ({mode}, ZeroCopySend): a record that fails to decrypt, sent with the client's Finished, gets BoringSSL's fatal alert before the handshake fails", () =>
            {
                (string server, int sslError, string? reason) = FaultWithFinished(kernelTx, kernelRx, zeroCopySend: true);
                Assert.True(server.StartsWith("handshake failed: TLS decrypt failed", StringComparison.Ordinal), $"not the record's fault: {server}");
                AssertAlert(reason, sslError);
            }, skip: tx && !ktls);
        }

        // Under kTLS receive the kernel fails the recv, and the connection ends as after the client's FIN: the log says why.
        runner.Test("tls (kTLS both ways): a client record that fails to decrypt is logged as IOX-TLS-001", () =>
        {
            using var stderr = new StderrCapture();
            (string server, _, _, _, _) = FaultThenDispose(kernelTx: true, kernelRx: true, End.Clean);
            Assert.True(server.StartsWith("read ended", StringComparison.Ordinal), $"the server's read never ended: {server}");
            Assert.True(stderr.Text.Contains("IOX-TLS-001 kTLS receive: a client record failed with -74 (Bad message), closing the connection", StringComparison.Ordinal),
                $"stderr had: [{stderr.Text}]");
        }, skip: !ktls);

        // Records written and not flushed don't go, so nothing BoringSSL sealed after them can: the alert would come with
        // a sequence number past them, and the client would fail to decrypt it. The FIN goes alone, as the session says.
        runner.Test("tls (BoringSSL, raw session): after a record of the client's fails to decrypt, ShutdownWrite with records written and not flushed sends the FIN alone, nothing the client can't decrypt", () =>
        {
            (string server, bool closeNotify, int sslError, string? reason) = RawFaultThenShutdown();
            Assert.True(server.StartsWith("TLS decrypt failed", StringComparison.Ordinal), $"the server's read never faulted: {server}");
            Assert.True(!closeNotify, "a close_notify after records that never went out");
            Assert.True(sslError != RawTlsStream.SslErrorSsl, $"the client met a record it couldn't decrypt: SSL error {sslError}, reason {reason ?? "none"}");
        });

        // The kernel refuses a record whose header no TLS record has before it decrypts anything, with EMSGSIZE for a length
        // past TLS's limit and EINVAL for a version other than 3,3. The connection ends as for one that fails to decrypt, and
        // the log says so too: the handler sees a clean end, so the line is all there is to tell what happened.
        foreach ((string what, byte[] header, string error) in new[]
                 {
                     ("a length past TLS's limit", new byte[] { 0x17, 0x03, 0x03, 0x48, 0x00 }, "-90 ("),
                     ("a version other than 3,3", new byte[] { 0x17, 0x03, 0x01, 0x00, 0x20 }, "-22 ("),
                 })
        {
            byte[] record = [.. header, .. new byte[32]];
            string expected = error;
            runner.Test($"tls (kTLS both ways): a client record with {what} is logged as IOX-TLS-001, with the kernel's error", () =>
            {
                using var stderr = new StderrCapture();
                (string server, _, _, _, _) = FaultThenDispose(kernelTx: true, kernelRx: true, End.Clean, record);
                Assert.True(server.StartsWith("read ended", StringComparison.Ordinal), $"the server's read never ended: {server}");
                Assert.True(stderr.Text.Contains($"IOX-TLS-001 kTLS receive: a client record failed with {expected}", StringComparison.Ordinal),
                    $"stderr had: [{stderr.Text}]");
            }, skip: !ktls);
        }

        // An end that sends no close_notify still sends what BoringSSL made: here the fatal alert for the client's record.
        foreach (End end in new[] { End.Faulted, End.Unflushed })
        {
            End e = end;
            string how = e == End.Faulted ? "a faulted end" : "a clean end with bytes written and not flushed, which a failed session can't encrypt,";
            runner.Test($"tls (BoringSSL): after a record of the client's fails to decrypt, {how} sends BoringSSL's fatal alert, then the FIN", () =>
            {
                (string server, bool closeNotify, int sslError, string? reason, _) = FaultThenDispose(kernelTx: false, kernelRx: false, e);
                Assert.True(server.StartsWith("read ended", StringComparison.Ordinal), $"the server's read never ended: {server}");
                Assert.True(!closeNotify, $"a close_notify after the client's record failed to decrypt ({server})");
                AssertAlert(reason, sslError);
            });
        }

        // Under kTLS send BoringSSL's alert is under keys the kernel now holds, and the kernel would send it as application
        // data: nothing BoringSSL made goes out after a record of the client's failed to decrypt, only what the handler left
        // to the end, which the kernel encrypts, then a bare FIN.
        foreach (End end in new[] { End.Clean, End.Faulted, End.Unflushed })
        {
            End e = end;
            string how = e switch { End.Clean => "a clean end", End.Faulted => "a faulted end", _ => "a clean end with bytes written and not flushed" };
            runner.Test($"tls (kTLS send): after a record of the client's fails to decrypt, {how} sends nothing BoringSSL made, and the FIN alone", () =>
            {
                (string server, bool closeNotify, int sslError, _, long after) = FaultThenDispose(kernelTx: true, kernelRx: false, e);
                Assert.True(server.StartsWith("read ended", StringComparison.Ordinal), $"the server's read never ended: {server}");
                long expected = e == End.Unflushed ? "lost".Length : 0;
                Assert.True(after == expected && !closeNotify && sslError == SslErrorSyscall,
                    $"{after} bytes after the answer (expected {expected}), close_notify {closeNotify}, SSL error {sslError} (a bare FIN is {SslErrorSyscall})");
            }, skip: !ktls);
        }
    }

    private const int SslErrorSyscall = 5;   // SSL_ERROR_SYSCALL: the stream ended with no alert

    private enum End { Clean, Faulted, Unflushed }

    // The server's alert for a record that failed to decrypt, as the client's BoringSSL reports it.
    private static void AssertAlert(string? reason, int sslError)
        => Assert.True(reason is not null && reason.Contains("ALERT_BAD_RECORD_MAC", StringComparison.Ordinal),
            $"no bad_record_mac alert from the server: SSL error {sslError}, reason {reason ?? "none"}");

    // An application-data record whose tag can't match: the bytes after the header are random.
    internal static byte[] BadRecord()
    {
        byte[] record = new byte[5 + 32];
        record[0] = 0x17;
        record[1] = 0x03;
        record[2] = 0x03;
        record[4] = 32;
        Random.Shared.NextBytes(record.AsSpan(5));
        return record;
    }

    // The client's Finished and a record that can't decrypt in one write: the handshake decrypts what came with the
    // Finished before the kTLS handoff, and fails there.
    private static (string Server, int SslError, string? Reason) FaultWithFinished(bool kernelTx, bool kernelRx, bool zeroCopySend = false)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx, KernelRx = kernelRx };
        var failed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var config = new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64, ZeroCopySend = zeroCopySend },
        };

        int port = TestServer.StartConfigured(async connection =>
        {
            try
            {
                TlsSession session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
                session.Dispose();
                failed.TrySetResult("the handshake completed");
            }
            catch (IOException e) when (e.Message.Contains("decrypt", StringComparison.Ordinal))
            {
                failed.TrySetResult($"handshake failed: {e.Message}");
            }
            catch (IOException)
            {
                // the harness probes the port with a raw TCP connection, which fails the handshake
            }
        }, config, r => TlsService.Start(r, options)).Port;

        using RawTlsStream client = RawTlsStream.ConnectWithFinished(port, BadRecord());
        client.Socket.ReceiveTimeout = 10_000;
        byte[] buffer = new byte[64];
        while (client.Read(buffer) > 0)
        {
        }

        string server = failed.Task.Wait(10_000) ? failed.Task.Result : "no end";
        return (server, client.LastError, client.ErrorReason);
    }

    // A pipe handler that answers a first line, then reads until its read ends, and disposes the pipe on the way out, as an
    // `await using` would. The client sends a record that can't decrypt once answered, or the one given, then reads to the
    // end: After is what it read past the answer.
    private static (string Server, bool CloseNotify, int SslError, string? Reason, long After) FaultThenDispose(bool kernelTx, bool kernelRx, End end,
        byte[]? record = null)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx, KernelRx = kernelRx };
        var ended = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.Start(async connection =>
        {
            TlsSession session;
            try
            {
                session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
            }
            catch (IOException)
            {
                return;   // the harness probes the port with a raw TCP connection, which fails the handshake
            }

            var pipe = new TlsConnectionDualPipe(connection, session);
            try
            {
                ReadResult first = await pipe.Input.ReadAsync();
                pipe.Input.AdvanceTo(first.Buffer.End);
                pipe.Output.Write("ok\n"u8);
                await pipe.Output.FlushAsync();

                while (true)
                {
                    ReadResult read = await pipe.Input.ReadAsync();
                    pipe.Input.AdvanceTo(read.Buffer.End);
                    if (read.IsCompleted)
                    {
                        ended.TrySetResult($"read ended, kTLS send {session.KernelTx}, receive {session.KernelRx}");
                        break;
                    }
                }
            }
            catch (IOException e)
            {
                ended.TrySetResult($"read ended with {e.Message}, kTLS send {session.KernelTx}, receive {session.KernelRx}");
                if (end == End.Faulted)
                {
                    pipe.Output.Complete(e);
                }
                else if (end == End.Unflushed)
                {
                    pipe.Output.Write("lost"u8);
                }
            }
            finally
            {
                await pipe.DisposeAsync();
            }
        }, r => TlsService.Start(r, options));

        using RawTlsStream client = RawTlsStream.Connect(port);
        client.Socket.ReceiveTimeout = 10_000;
        client.Write("hi\n"u8);
        byte[] buffer = new byte[64];
        Assert.True(client.Read(buffer) == 3, "the server never answered the first line");

        client.Socket.Send(record ?? BadRecord());

        long after = 0;
        for (int n; (n = client.Read(buffer)) > 0;)
        {
            after += n;
        }

        string server = ended.Task.Wait(10_000) ? ended.Task.Result : "no end";
        Assert.True(server.Contains($"kTLS send {kernelTx}, receive {kernelRx}", StringComparison.Ordinal), $"not the mode the case is for: {server}");
        return (server, client.CloseNotify, client.LastError, client.ErrorReason, after);
    }

    // A raw handler that answers a first line, writes more without flushing it, then reads; the client sends a record
    // that can't decrypt once answered, and reads to the end. The handler ends with TlsSession.ShutdownWrite.
    private static (string Server, bool CloseNotify, int SslError, string? Reason) RawFaultThenShutdown()
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath };
        var ended = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.Start(async connection =>
        {
            TlsSession session;
            try
            {
                session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
            }
            catch (IOException)
            {
                return;   // the harness probes the port with a raw TCP connection, which fails the handshake
            }

            try
            {
                session.Write(connection, "go\n"u8);
                await connection.FlushAsync();
                session.Write(connection, "staged\n"u8);   // written, not flushed
                while (true)
                {
                    RecvSnapshot snapshot = await connection.ReadAsync();
                    DecryptAll(connection, session, snapshot);
                    if (snapshot.IsClosed)
                    {
                        ended.TrySetResult("closed");
                        return;
                    }
                }
            }
            catch (IOException e)
            {
                ended.TrySetResult(e.Message);
            }
            finally
            {
                session.ShutdownWrite();
                session.Dispose();
            }
        }, r => TlsService.Start(r, options));

        using RawTlsStream client = RawTlsStream.Connect(port);
        client.Socket.ReceiveTimeout = 10_000;
        byte[] buffer = new byte[64];
        Assert.True(client.Read(buffer) == 3, "the server never answered the first line");

        client.Socket.Send(BadRecord());
        while (client.Read(buffer) > 0)
        {
        }

        string server = ended.Task.Wait(10_000) ? ended.Task.Result : "no end";
        return (server, client.CloseNotify, client.LastError, client.ErrorReason);
    }

    private static unsafe void DecryptAll(TcpConnection connection, TlsSession session, RecvSnapshot snapshot)
    {
        while (connection.TryGetItem(snapshot, out SpscRecvRing.Item item))
        {
            try
            {
                if (item.HasBuffer)
                {
                    session.Decrypt(item.Ptr, item.Len);
                }
            }
            finally
            {
                if (item.HasBuffer)
                {
                    connection.ReturnBuffer(in item);
                }
            }
        }
    }

    // Decrypts whatever arrives and publishes the first outcome that is not "more bytes needed":
    // either the fault, or a clean end of stream (which for this test is the wrong answer).
    private static Func<TcpConnection, Task> DecryptingHandler(TaskCompletionSource<string> reported)
        => async connection =>
        {
            Reactor reactor = connection.Reactor;
            TlsSession? session = null;
            try
            {
                // Outside the reporting path: the liveness probe's failed handshake is not what
                // this test is about, and counting it would let the test pass without the garbage.
                try
                {
                    session = await reactor.GetService<TlsService>()!.AcceptAsync(connection);
                }
                catch
                {
                    return;
                }

                while (true)
                {
                    RecvSnapshot snapshot = await connection.ReadAsync();

                    unsafe
                    {
                        while (connection.TryGetItem(snapshot, out SpscRecvRing.Item item))
                        {
                            try
                            {
                                if (item.HasBuffer)
                                {
                                    session.Decrypt(item.Ptr, item.Len);
                                }
                            }
                            finally
                            {
                                if (item.HasBuffer)
                                {
                                    connection.ReturnBuffer(in item);
                                }
                            }
                        }
                    }

                    if (session.Closed || snapshot.IsClosed)
                    {
                        reported.TrySetResult("clean end of stream");
                        return;
                    }
                }
            }
            catch (Exception e)
            {
                reported.TrySetResult(e.Message);
            }
            finally
            {
                session?.Dispose();
            }
        };
}
