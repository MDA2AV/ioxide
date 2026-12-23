using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using ioxide;
using ioxide.tls;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// Telling a stream that ENDED from a stream that was CUT: close_notify, a bare FIN, and what each
/// looks like to a caller holding only the pipe.
/// </summary>
internal static class TruncationTests
{
    public static void Register(Runner runner)
    {
        bool ktls = Sidecars.KtlsAvailable();

        runner.Test("tls truncation: control - close_notify and a bare FIN reach the session differently", () =>
        {
            (Ending ended, Ending cut) = BothShapes(Default());

            Assert.True(ended.Plaintext >= RequestBytes && cut.Plaintext >= RequestBytes,
                $"a request never reached the pipe: ended={ended.Plaintext} B, cut={cut.Plaintext} B");

            Assert.True(ended.SessionClosed,
                "the peer sent close_notify and the session did not record it - the two shapes below "
                + "are then the same connection twice and prove nothing");
            Assert.True(!cut.SessionClosed,
                "nothing sent close_notify on the cut stream, yet the session recorded one");
        });

        runner.Test("tls truncation: the pipe reports both endings alike, and the session is what tells them apart", () =>
        {
            // The property this module names as the one it cares most about, applied one line
            // further on than where it is enforced. TlsDecryptingPipeReader faults the pipe on a
            // TLS error precisely so that "a bad MAC or a truncated stream" cannot be mistaken for
            // "the peer hanging up politely" - but the OTHER truncation, a bare FIN with no
            // close_notify, returns from the pump and completes the pipe with NO exception, which
            // is byte-for-byte the observation a polite close produces.
            //
            // The comment says the difference "is left to the caller, which can still read
            // TlsSession.Closed". A caller can only do that if it HAS the session:
            // TlsConnectionDualPipe keeps its own private and exposes no accessor, and handing out
            // the IDuplexPipe alone is the entire point of that type - it is what Http2Connection
            // is given. So the consumer that most needs to ask is
            // structurally unable to, and nothing in the repo asks.
            //
            // The control test above establishes that these two connections really are different -
            // one sent close_notify, one did not - so what is asserted here is only whether the
            // pipe passes that difference on.
            (Ending ended, Ending cut) = BothShapes(Default());

            Assert.True(ended.Plaintext >= RequestBytes && cut.Plaintext >= RequestBytes,
                $"a request never reached the pipe: ended={ended.Plaintext} B, cut={cut.Plaintext} B");

            // Reviewed as a defect and kept, because it is the documented design and the stricter
            // reading breaks a common client. TlsDecryptingPipeReader says it outright: "close_notify
            // is a clean end of stream; a closed snapshot without one is the peer vanishing. Both
            // stop the pump, and the difference is left to the caller, which can still read
            // TlsSession.Closed." Faulting the cut one would fault every client that merely disposes
            // its SslStream without calling ShutdownAsync - the ordinary polite close - and a TLS
            // FAULT is kept and reported (see "garbage after the handshake faults the reader"), so
            // the reader does discriminate where the record layer gives it something to discriminate
            // on. The caller is not stuck: one that holds the session can read TlsSession.Closed,
            // and the control beside this test shows the session carries the difference.
            Assert.Equal("clean-eof", ended.Pipe);
            Assert.Equal("clean-eof", cut.Pipe);
            Assert.True(ended.SessionClosed && !cut.SessionClosed,
                $"the session must carry what the pipe deliberately does not: ended={ended.SessionClosed}, "
                + $"cut={cut.SessionClosed}");
        });

        runner.Test("tls truncation: the server ends its own stream with close_notify", () =>
        {
            // The mirror of everything above, and the reason it matters: a server that tore down
            // without close_notify would make every one of its own responses look truncated to a
            // client strict enough to check. TLS 1.2 on purpose - it is the one version that leaves
            // the alert's content type visible on the wire, so this can be asserted from the
            // records themselves rather than from a client library's interpretation of them.
            (string certPath, string keyPath) = TestCert.Ensure();
            var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath };

            int port = TestServer.Start(AnswerThenCloseHandler, r => TlsService.Start(r, options));

            (bool answered, byte[] inbound) = ReadUntilServerCloses(port, SslProtocols.Tls12);

            Assert.True(answered,
                "this test's server never answered, so the teardown observed below is not its own");

            List<byte> types = RecordTypes(inbound);
            Assert.True(types.Contains(ApplicationData),
                "no application-data record arrived, so the response was not read off the wire: "
                + Describe(types));
            Assert.True(types.Contains(Alert),
                "the server closed without a close_notify alert, which makes its own responses "
                + "indistinguishable from a truncation: " + Describe(types));
        });

        runner.Test("tls truncation (ktls tx): the server ends its own stream with close_notify, then the FIN", () =>
        {
            // TLS 1.3 hides record types, so the client tells the alert from a bare FIN by its own read of it.
            (string certPath, string keyPath) = TestCert.Ensure();
            var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = true };
            var kernelTx = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.Start(AnswerThenShutdownWriteHandler(kernelTx), r => TlsService.Start(r, options));

            using RawTlsStream client = RawTlsStream.Connect(port);
            var inbound = new MemoryStream();
            byte[] buffer = new byte[4096];
            for (int n; (n = client.Read(buffer)) > 0;)
            {
                inbound.Write(buffer, 0, n);
            }
            string answer = Encoding.ASCII.GetString(inbound.ToArray());

            Assert.True(answer.Contains(ResponseBody, StringComparison.Ordinal),
                "this test's server never answered, so the teardown observed below is not its own. "
                + $"Got {answer.Length} B: {answer}");
            Assert.True(kernelTx.Task.Wait(10_000) && kernelTx.Task.Result,
                "kTLS TX did not take this connection's write side, so its close_notify was BoringSSL's");
            Assert.True(client.CloseNotify, $"the server ended its stream without a close_notify alert (SSL error {client.LastError})");
            Assert.True(client.FinFollows(3_000), "no FIN right after the close_notify");
        }, skip: !ktls);

        runner.Test("tls truncation: a client's close_notify is answered with the server's own", () =>
        {
            // RFC 8446 6.1: each side sends close_notify before closing its write side, whichever
            // closed first. TLS 1.2 again, so the alert shows as a record type.
            (string certPath, string keyPath) = TestCert.Ensure();
            var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath };

            int port = TestServer.Start(ReadUntilPeerClosesHandler, r => TlsService.Start(r, options));

            using var sock = new TcpClient();
            sock.Connect("127.0.0.1", port);
            sock.ReceiveTimeout = 10_000;
            var tap = new RecordingStream(sock.GetStream());
            var ssl = new SslStream(tap, leaveInnerStreamOpen: true, (_, _, _, _) => true);
            ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
            {
                TargetHost = "localhost",
                EnabledSslProtocols = SslProtocols.Tls12,
            });
            int handshake = tap.Inbound.Length;

            ssl.ShutdownAsync().GetAwaiter().GetResult();
            var buffer = new byte[512];
            try
            {
                while (tap.Read(buffer, 0, buffer.Length) > 0)
                {
                }
            }
            catch (IOException)
            {
                // The records that arrived are already in the tap.
            }

            List<byte> types = RecordTypes(tap.Inbound[handshake..]);
            Assert.True(types.Contains(Alert),
                "the client sent close_notify and the server closed without its own: " + Describe(types));
        });

        foreach ((string mode, bool kernelTx) in new[] { ("BoringSSL", false), ("kTLS send", true) })
        {
            bool tx = kernelTx;
            runner.Test($"tls truncation ({mode}): TlsSession.ShutdownWrite() after a flushed answer ends the stream with a close_notify, then the FIN", () =>
            {
                RawEnd end = ShutdownWriteRaw(tx, unflushed: "");
                Assert.True(end.Answer == Response, $"the answer was cut: {end.Answer.Length} of {Response.Length} bytes");
                Assert.True(end.CloseNotify, $"the end without a close_notify (SSL error {end.SslError})");
                Assert.True(end.Fin, "no FIN right after the close_notify");
            }, skip: tx && !ktls);

            runner.Test($"tls truncation ({mode}): TlsSession.ShutdownWrite() with the answer's end written and not flushed doesn't certify it: what was flushed, then the FIN alone", () =>
            {
                RawEnd end = ShutdownWriteRaw(tx, unflushed: "-and-what-was-never-flushed");
                Assert.True(!end.CloseNotify || end.Answer.EndsWith("-and-what-was-never-flushed", StringComparison.Ordinal),
                    $"a close_notify after {end.Answer.Length} bytes, the last ones written never sent: a truncated answer certified whole");
                Assert.True(end.SslError != RawTlsStream.SslErrorSsl,
                    $"the client met a record it couldn't decrypt after {end.Answer.Length} bytes: the close_notify went ahead of records written before it");
                Assert.True(end.Answer.StartsWith(Response, StringComparison.Ordinal), $"what was flushed was cut: {end.Answer.Length} bytes");
            }, skip: tx && !ktls);

            // A flush still out is flushed: the close_notify waits for it, then the FIN follows.
            runner.Test($"tls truncation ({mode}): TlsSession.ShutdownWrite() with the answer's flush still out ends the stream after it: the answer whole, then a close_notify, then the FIN", () =>
            {
                RawEnd end = ShutdownWriteRaw(tx, unflushed: "", flushOut: true);
                Assert.True(end.Answer == Response, $"the answer was cut: {end.Answer.Length} of {Response.Length} bytes");
                Assert.True(end.CloseNotify, $"the end without a close_notify (SSL error {end.SslError}): a flush still out was taken for one never made");
                Assert.True(end.Fin, "no FIN right after the close_notify");
            }, skip: tx && !ktls);

            // Dispose() frees the session and sends nothing: the handler's return gives the FIN alone.
            runner.Test($"tls truncation ({mode}): a handler that ends with TlsSession.Dispose() alone sends no close_notify: the answer, then the FIN alone", () =>
            {
                RawEnd end = ShutdownWriteRaw(tx, unflushed: "", shutdownWrite: false);
                Assert.True(end.Answer == Response, $"the answer was cut: {end.Answer.Length} of {Response.Length} bytes");
                Assert.True(!end.CloseNotify, "a close_notify came from TlsSession.Dispose()");
                Assert.True(end.SslError != RawTlsStream.SslErrorSsl, "the client met a record it couldn't decrypt");
            }, skip: tx && !ktls);
        }

        RegisterKernelRx(runner, ktls);
        RegisterRecordTail(runner, ktls);
        RegisterEarlyCloseNotify(runner, ktls);
    }

    // A TLS 1.3 client that writes its request and closes its writing at once can have both reach the server with its
    // Finished, in one segment: the handshake then decrypts the request and reads the close_notify. The pipe has to end its
    // input there, as nothing more will come, or a handler reading to the end waits until the client gives up.
    private static void RegisterEarlyCloseNotify(Runner runner, bool ktls)
    {
        foreach ((string mode, bool tx, bool rx) in new[] { ("BoringSSL", false, false), ("kTLS send", true, false), ("kTLS both ways", true, true) })
        {
            bool kernelTx = tx, kernelRx = rx;
            runner.Test($"tls truncation ({mode}): a client's close_notify that came with its Finished ends the TLS pipe's input, and the client is answered", () =>
            {
                (string answer, bool closedAtHandshake, bool sentByKernel, long read) = EarlyCloseNotify(kernelTx, kernelRx);
                Assert.True(sentByKernel == kernelTx, $"the session's kTLS send is {sentByKernel}, not what the case is for");
                Assert.True(closedAtHandshake, "the client's close_notify didn't come with its Finished, so this proves nothing");
                Assert.True(answer == "got 7", $"the client got '{answer}'; the server read {read} bytes of its input and no end");
            }, skip: tx && !ktls);
        }
    }

    // The handler reads its pipe to the end, then answers with how much it read. The client's Finished, its request and its
    // close_notify go in one send, its TCP still open for the answer.
    private static (string Answer, bool ClosedAtHandshake, bool KernelTx, long Read) EarlyCloseNotify(bool kernelTx, bool kernelRx)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx, KernelRx = kernelRx };
        long read = -1;
        bool closedAtHandshake = false, sentByKernel = false;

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

            Volatile.Write(ref closedAtHandshake, session.Closed);
            Volatile.Write(ref sentByKernel, session.KernelTx);
            var pipe = new TlsConnectionDualPipe(connection, session);
            try
            {
                Volatile.Write(ref read, 0);
                while (true)
                {
                    ReadResult result = await pipe.Input.ReadAsync();
                    Interlocked.Add(ref read, result.Buffer.Length);
                    pipe.Input.AdvanceTo(result.Buffer.End);
                    if (result.IsCompleted)
                    {
                        break;
                    }
                }

                pipe.Output.Write(Encoding.ASCII.GetBytes($"got {Volatile.Read(ref read)}"));
                await pipe.Output.FlushAsync();
            }
            finally
            {
                await pipe.DisposeAsync();
            }
        }, r => TlsService.Start(r, options));

        using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        socket.Connect(System.Net.IPAddress.Loopback, port);
        var held = new HoldingStream(new NetworkStream(socket, ownsSocket: false));
        using var ssl = new SslStream(held, leaveInnerStreamOpen: true, (_, _, _, _) => true);
        ssl.AuthenticateAsClient(new SslClientAuthenticationOptions { TargetHost = "localhost", EnabledSslProtocols = SslProtocols.Tls13 });
        ssl.Write("request"u8);
        ssl.ShutdownAsync().GetAwaiter().GetResult();
        held.Release();

        socket.ReceiveTimeout = 10_000;
        var answer = new StringBuilder();
        try
        {
            var buffer = new byte[256];
            for (int n; (n = ssl.Read(buffer)) > 0;)
            {
                answer.Append(Encoding.ASCII.GetString(buffer, 0, n));
            }
        }
        catch (IOException)
        {
            // No answer in time: the caller's failure says where the server is.
        }

        return (answer.ToString(), Volatile.Read(ref closedAtHandshake), Volatile.Read(ref sentByKernel), Volatile.Read(ref read));
    }

    // Passes the first write, the ClientHello, and every read; holds the writes after it until Release sends them at once.
    private sealed class HoldingStream(Stream inner) : Stream
    {
        private readonly MemoryStream _held = new();
        private bool _first = true;

        public void Release() => inner.Write(_held.ToArray());

        public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            if (_first)
            {
                _first = false;
                inner.Write(buffer);
                return;
            }
            _held.Write(buffer);
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken token = default)
        {
            Write(buffer.Span);
            return default;
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken token)
        {
            Write(buffer.AsSpan(offset, count));
            return Task.CompletedTask;
        }

        public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);

        public override int Read(Span<byte> buffer) => inner.Read(buffer);

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken token = default) => inner.ReadAsync(buffer, token);

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken token)
            => inner.ReadAsync(buffer, offset, count, token);

        public override void Flush()
        {
        }

        public override Task FlushAsync(CancellationToken token) => Task.CompletedTask;

        public override bool CanRead => true;
        public override bool CanWrite => true;
        public override bool CanSeek => false;
        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();
    }

    // Under kTLS transmit the kernel's TLS layer counts a record as sent once it is built, and keeps the part TCP had no
    // room for, to push once there is room: the flush completes with it still there, and a FIN made before that push cuts
    // it. Here a client whose window, with the server's send buffer, can't hold one record reads only after the end. The
    // faulted end's FIN always cuts it, and that case stands for #737; the clean end's is kept back, so it never does.
    private static void RegisterRecordTail(Runner runner, bool ktls)
    {
        foreach ((string mode, bool kernelTx) in new[] { ("BoringSSL", false), ("kTLS send", true) })
        {
            foreach (bool clean in new[] { false, true })
            {
                bool tx = kernelTx, c = clean;
                string name = c
                    ? $"tls truncation ({mode}): a flushed record the socket took only in part arrives whole, then a clean Complete's close_notify, then the FIN{(tx ? ", its reactor held until the client has the record (#737)" : "")}"
                    : $"tls truncation ({mode}): a flushed record the socket took only in part arrives whole before a faulted Complete's FIN";
                Action body = () =>
                {
                    RawEnd got = RecordTailThenFin(tx, c);
                    Assert.True(got.Answer.Length == Record,
                        $"{got.Answer.Length} of {Record} bytes flushed arrived before the end (SSL error {got.SslError})");
                    Assert.True(got.CloseNotify == c, c ? "no close_notify after a clean Complete" : "a close_notify after a faulted Complete");
                    Assert.True(got.Fin, "no FIN right after the close_notify");
                };

                if (tx && !c)
                {
                    runner.Pending(name, body,
                        "#737: the kernel's TLS layer pushes a record's tail after the send completed, and shutdown(SHUT_WR) doesn't wait for it",
                        failsWith: $"of {Record} bytes", skip: !ktls);
                }
                else
                {
                    runner.Test(name, body, skip: tx && !ktls);
                }
            }
        }
    }

    private const int Record = 16 * 1024;   // one whole record's plaintext

    // One record flushed, then the writer completed, cleanly (a close_notify, then the FIN) or with a fault (the FIN alone).
    // The client reads only once that end is made, or, over BoringSSL, whose flush waits for the client, once the flush waits.
    private static RawEnd RecordTailThenFin(bool kernelTx, bool clean)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx };
        var ready = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.Start(async connection =>
        {
            TlsSession tls;
            try
            {
                tls = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
            }
            catch (IOException)
            {
                return;   // the harness probes the port with a raw TCP connection, which fails the handshake
            }

            var pipe = new TlsConnectionDualPipe(connection, tls);
            try
            {
                TcpSockets.SetSendBuffer(connection.ClientFd, 4096);
                pipe.Output.Write(new byte[Record]);
                ValueTask<FlushResult> flush = pipe.Output.FlushAsync();
                ready.TrySetResult(tls.KernelTx);   // BoringSSL's flush waits for the client
                await flush;
                pipe.Output.Complete(clean ? null : new InvalidOperationException("the answer failed"));
                ended.TrySetResult();
                if (kernelTx && clean)
                {
                    // The close_notify and the kernel's push of the rest wait for the same room, and the scheduler picks which
                    // gets it. The FIN is the reactor's to make: blocked here, it makes none ahead of that push. To go with #737.
                    received.Task.Wait(10_000);
                }

                while (true)
                {
                    RecvSnapshot snapshot = await connection.ReadAsync();
                    while (connection.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (item.HasBuffer)
                        {
                            connection.ReturnBuffer(in item);
                        }
                    }

                    if (snapshot.IsClosed)
                    {
                        break;
                    }
                }
            }
            finally
            {
                await pipe.DisposeAsync();
            }
        }, r => TlsService.Start(r, options));

        using RawTlsStream client = RawTlsStream.Connect(port, receiveBuffer: 4096);
        client.Socket.ReceiveTimeout = 10_000;
        Assert.True(ready.Task.Wait(10_000) && ready.Task.Result == kernelTx, $"the session isn't kTLS send {kernelTx}, as the case is for");
        if (kernelTx)
        {
            Assert.True(ended.Task.Wait(10_000), "the server never made its end");
        }

        var inbound = new MemoryStream();
        byte[] buffer = new byte[4096];
        for (int n; (n = client.Read(buffer)) > 0;)
        {
            inbound.Write(buffer, 0, n);
            if (inbound.Length >= Record)
            {
                received.TrySetResult();
            }
        }
        received.TrySetResult();   // cut short: the reactor needn't wait it out

        bool fin = !client.CloseNotify || client.FinFollows(3_000);
        return new RawEnd(Encoding.ASCII.GetString(inbound.ToArray()), client.CloseNotify, client.LastError, fin);
    }

    private readonly record struct RawEnd(string Answer, bool CloseNotify, int SslError, bool Fin);

    // A handler on the raw session: the answer written and flushed, the flush awaited unless flushOut, then what is given
    // written and not flushed, then TlsSession.ShutdownWrite(); it reads on until the client hangs up. Without shutdownWrite
    // it returns there, and its finally's Dispose() is its end.
    private static RawEnd ShutdownWriteRaw(bool kernelTx, string unflushed, bool flushOut = false, bool shutdownWrite = true)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx };
        var session = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.Start(async connection =>
        {
            TlsSession? tls = null;
            try
            {
                tls = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
                session.TrySetResult(tls.KernelTx == kernelTx);

                tls.Write(connection, Encoding.ASCII.GetBytes(Response));
                if (flushOut)
                {
                    _ = connection.FlushAsync();   // on the reactor its send is submitted at once, and is out until a later pass
                }
                else
                {
                    await connection.FlushAsync();
                }
                tls.Write(connection, Encoding.ASCII.GetBytes(unflushed));   // not flushed
                if (!shutdownWrite)
                {
                    return;
                }
                tls.ShutdownWrite();

                while (true)
                {
                    RecvSnapshot snapshot = await connection.ReadAsync();
                    while (connection.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (item.HasBuffer)
                        {
                            connection.ReturnBuffer(in item);
                        }
                    }

                    if (snapshot.IsClosed)
                    {
                        break;
                    }
                }
            }
            catch (IOException)
            {
                // The harness probes the port with a raw TCP connection, which fails the handshake.
            }
            finally
            {
                tls?.Dispose();
            }
        }, r => TlsService.Start(r, options));

        using RawTlsStream client = RawTlsStream.Connect(port);
        client.Socket.ReceiveTimeout = 10_000;
        var inbound = new MemoryStream();
        byte[] buffer = new byte[4096];
        for (int n; (n = client.Read(buffer)) > 0;)
        {
            inbound.Write(buffer, 0, n);
        }

        Assert.True(session.Task.Wait(10_000) && session.Task.Result, $"the session isn't kTLS send {kernelTx}, as the case is for");
        bool fin = client.CloseNotify ? client.FinFollows(3_000) : true;
        return new RawEnd(Encoding.ASCII.GetString(inbound.ToArray()), client.CloseNotify, client.LastError, fin);
    }

    private static async Task ReadUntilPeerClosesHandler(TcpConnection connection)
    {
        Reactor reactor = connection.Reactor;
        TlsSession? session = null;
        TlsConnectionDualPipe? pipe = null;
        try
        {
            session = await reactor.GetService<TlsService>().AcceptAsync(connection);
            pipe = new TlsConnectionDualPipe(connection, session);
            while (true)
            {
                ReadResult read = await pipe.Input.ReadAsync();
                pipe.Input.AdvanceTo(read.Buffer.End);
                if (read.IsCompleted)
                {
                    break;   // the client's close_notify
                }
            }
        }
        catch
        {
            // The harness probes the port with a raw TCP connection, which fails the handshake.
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
        }
    }

    /// <summary>
    /// Under kTLS RX the kernel decrypts, so BoringSSL never sees the peer's close_notify at all -
    /// which is worth asking about precisely because <see cref="TlsSession.Closed"/> is the accessor
    /// the userspace pump's own comment points a caller at.
    /// </summary>
    private static void RegisterKernelRx(Runner runner, bool ktls)
    {
        const string closedName =
            "tls truncation (ktls rx): a peer's close_notify still reaches TlsSession.Closed";
        const string controlName =
            "tls truncation (ktls rx): control - the kernel really took the read side";

        if (!ktls)
        {
            runner.Test(controlName, () => { }, skip: true);
            runner.Test(closedName, () => { }, skip: true);
            return;
        }

        runner.Test(controlName, () =>
        {
            // Without this the test below could pass or fail for the ordinary userspace reason.
            // The handoff is conditional at run time - a connection whose records keep arriving
            // cut past the handoff's bound keeps the BoringSSL path - so "kTLS RX was configured" is
            // not the same claim as "kTLS RX happened".
            (Ending ended, Ending cut) = BothShapes(KernelRx());

            Assert.True(ended.KernelRx && cut.KernelRx,
                $"the kTLS RX handoff did not happen: ended={ended.KernelRx}, cut={cut.KernelRx}");
            Assert.True(ended.Plaintext >= RequestBytes && cut.Plaintext >= RequestBytes,
                $"a request never reached the pipe: ended={ended.Plaintext} B, cut={cut.Plaintext} B");
        });

        runner.Test(closedName, () =>
        {
            // With the kernel decrypting, the close_notify alert never reaches BoringSSL: the ring's
            // plain recv stops at it with EIO and the kernel keeps it queued. Closed, documented as
            // "true once the peer sent close_notify", has to read it from there (#346).
            //
            // That is the last accessor standing. The pipe already cannot tell the two apart; if
            // the session could not either, a connection that ended politely and one that was cut
            // would be identical in every value ioxide exposes.
            (Ending ended, Ending cut) = BothShapes(KernelRx());

            Assert.True(!cut.SessionClosed, "nothing sent close_notify on the cut stream");
            Assert.True(ended.SessionClosed,
                "the peer sent close_notify under kTLS RX and TlsSession.Closed stayed false, so "
                + "every connection on this path reports itself truncated");
        });
    }

    private static TlsOptions Default()
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        return new TlsOptions { CertificatePath = certPath, KeyPath = keyPath };
    }

    private static TlsOptions KernelRx()
    {
        (string certPath, string keyPath) = TestCert.Ensure();

        // RX is programmed at the same handoff as TX and is refused on its own.
        return new TlsOptions
        {
            CertificatePath = certPath,
            KeyPath = keyPath,
            KernelTx = true,
            KernelRx = true,
        };
    }

    private const string EndedPath = "/ended";
    private const string CutPath = "/cut";

    /// <summary>The shortest request either shape sends, so "the pipe saw nothing" cannot pass.</summary>
    private const int RequestBytes = 30;

    /// <summary>
    /// The barrier response, with a body only this file ever writes. Asserting on the MARKER rather
    /// than on a byte count is what separates "my server answered" from "something answered": test
    /// servers bind with SO_REUSEPORT, so a port window shared with another process's suite is
    /// answered by that process's handler and every later assertion is about the wrong connection.
    /// </summary>
    private const string ResponseBody = "truncation-probe";

    private static readonly string Response =
        $"HTTP/1.1 200 OK\r\nContent-Length: {ResponseBody.Length}\r\n\r\n{ResponseBody}";

    /// <summary>What one connection looked like when its inbound stream stopped.</summary>
    private sealed class Ending
    {
        /// <summary>What a consumer holding ONLY the IDuplexPipe saw: a clean EOF, or a fault.</summary>
        public string Pipe = "nothing";

        /// <summary><see cref="TlsSession.Closed"/> - the value the dual pipe does not expose.</summary>
        public bool SessionClosed;

        public bool KernelRx;

        /// <summary>Request bytes that actually arrived, so a vacuous run is visible.</summary>
        public int Plaintext;

        public override string ToString()
            => $"pipe={Pipe} sessionClosed={SessionClosed} kernelRx={KernelRx} plaintext={Plaintext}";
    }

    /// <summary>
    /// Drives both closing shapes against one server and reports how each ended. Sequential rather
    /// than concurrent: the two are keyed by request path, and one connection at a time keeps a
    /// failure attributable to the shape it came from.
    /// </summary>
    private static (Ending Ended, Ending Cut) BothShapes(TlsOptions options)
    {
        var reports = NewReports();
        int port = TestServer.Start(EndingHandler(reports), r => TlsService.Start(r, options));

        Ending ended = Drive(port, EndedPath, Close.CloseNotifyThenFin, reports);
        Ending cut = Drive(port, CutPath, Close.BareFin, reports);
        return (ended, cut);
    }

    private static ConcurrentDictionary<string, TaskCompletionSource<Ending>> NewReports()
        => new()
        {
            [EndedPath] = new TaskCompletionSource<Ending>(TaskCreationOptions.RunContinuationsAsynchronously),
            [CutPath] = new TaskCompletionSource<Ending>(TaskCreationOptions.RunContinuationsAsynchronously),
        };

    private enum Close
    {
        /// <summary>The polite one: a close_notify record, then the FIN.</summary>
        CloseNotifyThenFin,

        /// <summary>The truncation: the FIN alone, with no close_notify ahead of it.</summary>
        BareFin,
    }

    /// <summary>
    /// Serves one connection through <see cref="TlsConnectionDualPipe"/> and reports how its inbound
    /// stream stopped - as seen through the pipe, and as recorded in the session beside it. Keyed by
    /// the request path, so both closing shapes can share one server.
    ///
    /// It answers the request before reading on, which is the barrier the whole file rests on: it
    /// tells the client that the server is past its handshake. Without it the client's close races
    /// the server's accept, and under kTLS that race is not merely a slow test - programming the
    /// socket's ULP on a connection the peer has already FINed fails with ENOTCONN and the
    /// handshake is lost.
    /// </summary>
    private static Func<TcpConnection, Task> EndingHandler(
        ConcurrentDictionary<string, TaskCompletionSource<Ending>> reports)
        => async connection =>
        {
            Reactor reactor = connection.Reactor;
            TlsSession? session = null;
            TlsConnectionDualPipe? pipe = null;
            var ending = new Ending();
            var request = new StringBuilder();

            try
            {
                // Outside the reporting path: the harness probes the port with a raw TCP
                // connection, which fails the handshake and never sends a request of its own.
                try
                {
                    session = await reactor.GetService<TlsService>()!.AcceptAsync(connection);
                }
                catch
                {
                    return;
                }

                pipe = new TlsConnectionDualPipe(connection, session);

                try
                {
                    if (await ReadHeadAsync(pipe.Input, request, ending))
                    {
                        pipe.Output.Write(Encoding.ASCII.GetBytes(Response));
                        await pipe.Output.FlushAsync();

                        await ReadToEndAsync(pipe.Input, ending);
                    }
                }
                catch (Exception e)
                {
                    ending.Pipe = "fault: " + e.Message;
                }

                ending.SessionClosed = session.Closed;
                ending.KernelRx = session.KernelRx;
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

                string? path = PathOf(request.ToString());
                if (path is not null && reports.TryGetValue(path, out TaskCompletionSource<Ending>? report))
                {
                    report.TrySetResult(ending);
                }
            }
        };

    /// <summary>Reads until the blank line that ends the head. False means the stream stopped first.</summary>
    private static async Task<bool> ReadHeadAsync(PipeReader input, StringBuilder request, Ending ending)
    {
        while (true)
        {
            ReadResult read = await input.ReadAsync();

            foreach (ReadOnlyMemory<byte> segment in read.Buffer)
            {
                request.Append(Encoding.ASCII.GetString(segment.Span));
            }

            ending.Plaintext += (int)read.Buffer.Length;
            input.AdvanceTo(read.Buffer.End);

            if (request.ToString().Contains("\r\n\r\n", StringComparison.Ordinal))
            {
                return true;
            }

            if (read.IsCompleted)
            {
                ending.Pipe = "clean-eof";
                return false;
            }
        }
    }

    private static async Task ReadToEndAsync(PipeReader input, Ending ending)
    {
        while (true)
        {
            ReadResult read = await input.ReadAsync();
            ending.Plaintext += (int)read.Buffer.Length;
            input.AdvanceTo(read.Buffer.End);

            if (read.IsCompleted)
            {
                ending.Pipe = "clean-eof";
                return;
            }
        }
    }

    private static string? PathOf(string request)
    {
        string[] parts = request.Split(' ', 3);
        return parts.Length >= 2 && parts[1].StartsWith('/') ? parts[1] : null;
    }

    /// <summary>
    /// Sends one request, waits for the answer, and then closes the way <paramref name="how"/> asks.
    /// The socket stays open until the server has reported: closing it while the server is still
    /// writing sends an RST, which is a third shape neither test is about.
    /// </summary>
    private static Ending Drive(int port, string path, Close how,
        ConcurrentDictionary<string, TaskCompletionSource<Ending>> reports)
    {
        using var sock = new TcpClient();
        sock.Connect("127.0.0.1", port);
        sock.SendTimeout = 10_000;
        sock.ReceiveTimeout = 10_000;

        var ssl = new SslStream(sock.GetStream(), leaveInnerStreamOpen: true, (_, _, _, _) => true);
        ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            EnabledSslProtocols = SslProtocols.Tls13,
        });

        ssl.Write(Encoding.ASCII.GetBytes($"GET {path} HTTP/1.1\r\nhost: localhost\r\n\r\n"));
        ssl.Flush();

        string answer = ReadResponse(ssl);
        Assert.True(answer.Contains(ResponseBody, StringComparison.Ordinal),
            $"this test's server never answered {path} - it may not be past its handshake, or the "
            + $"port is shared with another process's listener. Got {answer.Length} B: {answer}");

        // The ONLY difference between the two shapes on the wire. SslStream emits close_notify from
        // ShutdownAsync and from nowhere else - disposing it does not - so the cut case simply never
        // asks for one, and the FIN below arrives on its own.
        if (how == Close.CloseNotifyThenFin)
        {
            ssl.ShutdownAsync().GetAwaiter().GetResult();
        }

        sock.Client.Shutdown(SocketShutdown.Send);

        TaskCompletionSource<Ending> report = reports[path];
        Assert.True(report.Task.Wait(TimeSpan.FromSeconds(20)),
            $"the server never reported how the stream at {path} ended");

        return report.Task.Result;
    }

    private static string ReadResponse(SslStream ssl)
    {
        var buffer = new byte[512];
        int total = 0;

        while (total < Response.Length)
        {
            int n = ssl.Read(buffer, total, buffer.Length - total);
            if (n <= 0)
            {
                break;
            }
            total += n;
        }

        return Encoding.ASCII.GetString(buffer, 0, total);
    }

    // Serves one request and closes, so the SERVER is the side that ends the stream.
    private static async Task AnswerThenCloseHandler(TcpConnection connection)
    {
        Reactor reactor = connection.Reactor;
        TlsSession? session = null;
        TlsConnectionDualPipe? pipe = null;
        try
        {
            session = await reactor.GetService<TlsService>()!.AcceptAsync(connection);
            pipe = new TlsConnectionDualPipe(connection, session);

            ReadResult read = await pipe.Input.ReadAsync();
            pipe.Input.AdvanceTo(read.Buffer.End);

            pipe.Output.Write(Encoding.ASCII.GetBytes(Response));
            await pipe.Output.FlushAsync();
        }
        catch
        {
            // The harness probes the port with a raw TCP connection, which fails the handshake.
        }
        finally
        {
            if (pipe is not null)
            {
                await pipe.DisposeAsync();   // this is the teardown whose close_notify is asserted
            }
            else
            {
                session?.Dispose();
            }
        }
    }

    // Answers, then TlsSession.ShutdownWrite(): close_notify, then the FIN. Then reads until the client hangs up.
    private static Func<TcpConnection, Task> AnswerThenShutdownWriteHandler(TaskCompletionSource<bool> kernelTx)
        => async connection =>
        {
            Reactor reactor = connection.Reactor;
            TlsSession? session = null;
            try
            {
                session = await reactor.GetService<TlsService>()!.AcceptAsync(connection);
                kernelTx.TrySetResult(session.KernelTx);

                session.Write(connection, Encoding.ASCII.GetBytes(Response));
                await connection.FlushAsync();
                session.ShutdownWrite();   // this is the end whose close_notify is asserted

                while (true)
                {
                    RecvSnapshot snapshot = await connection.ReadAsync();
                    while (connection.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (item.HasBuffer)
                        {
                            connection.ReturnBuffer(in item);
                        }
                    }

                    if (snapshot.IsClosed)
                    {
                        break;
                    }
                }
            }
            catch
            {
                // The harness probes the port with a raw TCP connection, which fails the handshake.
            }
            finally
            {
                session?.Dispose();
            }
        };

    private const byte Alert = 21;
    private const byte ApplicationData = 23;

    /// <summary>
    /// Requests, then reads to the end of the stream, and hands back every ciphertext byte the
    /// server sent - captured under the SslStream, because the framing is what carries the answer.
    /// </summary>
    private static (bool Answered, byte[] Inbound) ReadUntilServerCloses(int port, SslProtocols protocols)
    {
        using var sock = new TcpClient();
        sock.Connect("127.0.0.1", port);
        sock.SendTimeout = 10_000;
        sock.ReceiveTimeout = 10_000;

        var tap = new RecordingStream(sock.GetStream());
        var ssl = new SslStream(tap, leaveInnerStreamOpen: true, (_, _, _, _) => true);
        ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            EnabledSslProtocols = protocols,
        });

        ssl.Write(Encoding.ASCII.GetBytes("GET /close HTTP/1.1\r\nhost: localhost\r\n\r\n"));
        ssl.Flush();

        var answer = new StringBuilder();
        var buffer = new byte[512];

        try
        {
            while (true)
            {
                int n = ssl.Read(buffer, 0, buffer.Length);
                if (n <= 0)
                {
                    break;
                }
                answer.Append(Encoding.ASCII.GetString(buffer, 0, n));
            }
        }
        catch (IOException)
        {
            // A stream the client considers broken is still a stream whose records were captured;
            // whether an alert was among them is the question, and the tap already has the answer.
        }

        return (answer.ToString().Contains(ResponseBody, StringComparison.Ordinal), tap.Inbound);
    }

    /// <summary>
    /// The content type of every whole TLS record that arrived, in order. TLS 1.2 keeps that type
    /// in the clear - which is the only reason this can be read at all.
    /// </summary>
    private static List<byte> RecordTypes(byte[] inbound)
    {
        var types = new List<byte>();

        for (int at = 0; at + 5 <= inbound.Length;)
        {
            int length = (inbound[at + 3] << 8) | inbound[at + 4];
            if (at + 5 + length > inbound.Length)
            {
                break;   // a partial record: the connection ended mid-frame
            }

            types.Add(inbound[at]);
            at += 5 + length;
        }

        return types;
    }

    private static string Describe(List<byte> types)
        => types.Count == 0 ? "no whole records at all" : "record types " + string.Join(",", types);

    /// <summary>
    /// A pass-through that keeps a copy of everything READ from the socket, so a test can look at
    /// the record framing the SslStream above it consumed and threw away.
    /// </summary>
    private sealed class RecordingStream(Stream inner) : Stream
    {
        private readonly MemoryStream _seen = new();

        public byte[] Inbound
        {
            get
            {
                lock (_seen)
                {
                    return _seen.ToArray();
                }
            }
        }

        private void Record(ReadOnlySpan<byte> read)
        {
            lock (_seen)
            {
                _seen.Write(read);
            }
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            int n = inner.Read(buffer, offset, count);
            if (n > 0)
            {
                Record(buffer.AsSpan(offset, n));
            }
            return n;
        }

        public override int Read(Span<byte> buffer)
        {
            int n = inner.Read(buffer);
            if (n > 0)
            {
                Record(buffer[..n]);
            }
            return n;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken token = default)
        {
            int n = await inner.ReadAsync(buffer, token);
            if (n > 0)
            {
                Record(buffer.Span[..n]);
            }
            return n;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken token)
            => ReadAsync(buffer.AsMemory(offset, count), token).AsTask();

        public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);

        public override void Write(ReadOnlySpan<byte> buffer) => inner.Write(buffer);

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken token = default)
            => inner.WriteAsync(buffer, token);

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken token)
            => inner.WriteAsync(buffer, offset, count, token);

        public override void Flush() => inner.Flush();

        public override Task FlushAsync(CancellationToken token) => inner.FlushAsync(token);

        public override bool CanRead => inner.CanRead;
        public override bool CanWrite => inner.CanWrite;
        public override bool CanSeek => false;
        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();
    }
}
