using System.Buffers;
using System.IO.Pipelines;
using ioxide;
using ioxide.tls;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// What <see cref="TlsSession.Decrypt"/> does when the stream is not merely incomplete but wrong.
///
/// This is the raw path - the one Kestrel's transport, GenHTTP's engine and every hand-written
/// handler already use - so the behaviour asserted here is what every existing caller gets, with no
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
                (string server, bool closeNotify, int sslError) = FaultThenDispose(kernelTx, kernelRx);
                Assert.True(server.StartsWith("read ended", StringComparison.Ordinal), $"the server's read never ended: {server}");
                Assert.True(!closeNotify, $"a close_notify after the client's record failed to decrypt ({server})");
                Assert.True(sslError != 0, "the client's read never ended");
            }, skip: tx && !ktls);
        }
    }

    // A pipe handler that answers a first line, then reads until its read ends, and disposes the pipe on the way out, as an
    // `await using` would. The client sends a record that can't decrypt once answered, then reads to the end.
    private static (string Server, bool CloseNotify, int SslError) FaultThenDispose(bool kernelTx, bool kernelRx)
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

        // An application-data record whose tag can't match: the bytes after the header are random.
        byte[] record = new byte[5 + 32];
        record[0] = 0x17;
        record[1] = 0x03;
        record[2] = 0x03;
        record[4] = 32;
        Random.Shared.NextBytes(record.AsSpan(5));
        client.Socket.Send(record);

        while (client.Read(buffer) > 0)
        {
        }

        string server = ended.Task.Wait(10_000) ? ended.Task.Result : "no end";
        Assert.True(server.Contains($"kTLS send {kernelTx}, receive {kernelRx}", StringComparison.Ordinal), $"not the mode the case is for: {server}");
        return (server, client.CloseNotify, client.LastError);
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
