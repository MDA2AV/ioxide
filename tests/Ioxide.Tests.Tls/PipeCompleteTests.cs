using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// Completing an ioxide pipe's writer ends the writing on the socket, as completing a <see cref="Pipe"/>'s writer ends what
/// its reader gets: what was written goes out, the unflushed part included, then the FIN, and over TLS a close_notify
/// before it. The read side stays open, and writing after it is refused. Over TCP, BoringSSL, kTLS send and kTLS both
/// ways: a small answer, and 8 MiB to a client that starts reading late and reads slowly, so the send buffer is full when
/// the close_notify goes out. And the pattern of an application that completes the input, then the output, then disposes
/// the TLS pipe: one close_notify, then the FIN.
/// </summary>
internal static class PipeCompleteTests
{
    private static readonly ServerConfig Config = new()
    {
        RecvBufferSize = 4096,
        RecvSlots = 256,
        Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = 10_000 },
    };

    private const int Large = 8 << 20;

    private sealed record Mode(string Name, bool Tls, bool KernelTx, bool KernelRx, bool Skip);

    public static void Register(Runner runner)
    {
        bool ktls = Sidecars.KtlsAvailable();
        Mode[] modes =
        [
            new("TCP", false, false, false, false),
            new("BoringSSL", true, false, false, false),
            new("kTLS send", true, true, false, !ktls),
            new("kTLS both ways", true, true, true, !ktls),
        ];

        foreach (Mode mode in modes)
        {
            Mode m = mode;
            string end = m.Tls ? "a close_notify, then the FIN" : "the FIN";

            runner.Test($"pipe complete ({m.Name}): completing the writer sends what was written, unflushed, then {end}; the read side stays open, and writing after it is refused", () =>
            {
                Run(m, size: 5, appPattern: false);
            }, m.Skip, timeoutMs: 30_000);

            runner.Test($"pipe complete ({m.Name}): 8 MiB to a client that reads late and slowly, the last 64 KiB unflushed, arrives whole, then {end}", () =>
            {
                Run(m, size: Large, appPattern: false);
            }, m.Skip, timeoutMs: 60_000);

            runner.Test($"pipe complete ({m.Name}): 8 MiB flushed, then completed at once while the client still reads, so the send buffer is full: whole, then {end}", () =>
            {
                Run(m, size: Large, appPattern: false, flushAll: true);
            }, m.Skip, timeoutMs: 60_000);

            runner.Test($"pipe complete ({m.Name}): completing the input, then the output, then disposing the pipe sends {(m.Tls ? "one close_notify, then the FIN" : "the FIN")}", () =>
            {
                Run(m, size: 5, appPattern: true);
            }, m.Skip, timeoutMs: 30_000);

            if (m.Tls)
            {
                runner.Test($"pipe complete ({m.Name}): the writer of a connection already aborted, completed, sends no close_notify", () =>
                {
                    Aborted(m);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe cancel ({m.Name}): a TLS pipe's cancel gives what was flushed, then a close_notify, then the FIN", () =>
                {
                    Cancelled(m, Large: false);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe cancel ({m.Name}): a flush of 8 MiB to a slow reader, cancelled while it is out, goes on whole, then a close_notify, then the FIN", () =>
                {
                    Cancelled(m, Large: true);
                }, m.Skip, timeoutMs: 60_000);

                runner.Test($"pipe cancel ({m.Name}): TcpConnection.Abort() on a TLS connection gives what was flushed, then a bare FIN", () =>
                {
                    DirectAbort(m);
                }, m.Skip, timeoutMs: 30_000);
            }
        }
    }

    private static void Run(Mode mode, int size, bool appPattern, bool flushAll = false)
    {
        var options = new TlsOptions();
        if (mode.Tls)
        {
            (string certPath, string keyPath) = TestCert.Ensure();
            options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = mode.KernelTx, KernelRx = mode.KernelRx };
        }
        var server = new ServerSide();
        Action<Reactor>? onStart = mode.Tls ? r => TlsService.Start(r, options) : null;
        (int port, _, _) = TestServer.StartConfigured(Handler(mode, size, appPattern, flushAll, server), Config, onStart);

        long total = 0;
        bool closeNotify = false, bareEof = false, finFollows;
        Socket socket;
        RawTlsStream? tls = null;
        if (mode.Tls)
        {
            tls = RawTlsStream.Connect(port);
            socket = tls.Socket;
            tls.Write("go"u8);
        }
        else
        {
            socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            socket.Connect(IPAddress.Loopback, port);
            socket.Send("go"u8);
        }

        try
        {
            if (size == Large)
            {
                Thread.Sleep(500);   // the server's send buffer fills meanwhile
            }

            byte[] buffer = new byte[16 * 1024];
            socket.ReceiveTimeout = 20_000;
            for (int reads = 1; ; reads++)
            {
                int n = tls is not null ? tls.Read(buffer) : socket.Receive(buffer);
                if (n == 0)
                {
                    break;
                }
                total += n;
                if (size == Large && reads % 4 == 0)
                {
                    Thread.Sleep(1);   // a slow reader
                }
            }

            if (tls is not null)
            {
                closeNotify = tls.CloseNotify;
                bareEof = tls.BareEof;
                finFollows = tls.FinFollows(3_000);   // right after the close_notify: nothing more, a second one included
            }
            else
            {
                finFollows = true;   // the read above returned 0: the FIN
            }

            // The read side is still open: what the client sends now reaches the handler.
            if (!appPattern)
            {
                if (tls is not null)
                {
                    tls.Write("bye"u8);
                }
                else
                {
                    socket.Send("bye"u8);
                }
            }

            Assert.True(server.Session.Task.Wait(5_000), "the handler never got its session");
            Assert.True(server.Session.Task.Result == (mode.KernelTx, mode.KernelRx),
                $"the session is kTLS send {server.Session.Task.Result.Tx}, receive {server.Session.Task.Result.Rx}, not what the test is for");
            Assert.Equal(size, total);
            if (mode.Tls)
            {
                Assert.True(closeNotify, $"{total} of {size} bytes, then {(bareEof ? "the end without a close_notify" : "nothing")}");
            }
            Assert.True(finFollows, "no FIN right after the close_notify");

            if (!appPattern)
            {
                Assert.True(server.Refused.Task.Wait(5_000) && server.Refused.Task.Result, "writing after Complete was not refused");
                Assert.True(server.Bye.Task.Wait(5_000) && server.Bye.Task.Result, "what the client sent after the end never reached the handler");
            }
        }
        finally
        {
            if (tls is not null)
            {
                tls.Dispose();
            }
            else
            {
                socket.Dispose();
            }
        }
    }

    // The handler answers, aborts the connection, waits for the abort to land, then completes the writer: the client gets
    // the answer and the end, with no close_notify after it, and no record it can't decrypt.
    private static void Aborted(Mode mode)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = mode.KernelTx, KernelRx = mode.KernelRx };
        var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        (int port, _, _) = TestServer.StartConfigured(async connection =>
        {
            TlsSession session;
            try
            {
                session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
            }
            catch (IOException)
            {
                return;
            }
            await using var pipe = new TlsConnectionDualPipe(connection, session);
            ReadResult go = await pipe.Input.ReadAsync();
            pipe.Input.AdvanceTo(go.Buffer.End);
            pipe.Output.Write("answer"u8);
            await pipe.Output.FlushAsync();

            connection.Abort();
            while (!connection.IsClosed)
            {
                await Task.Delay(5);
            }
            await new ReactorSwitch(connection.RingHost);
            pipe.Output.Complete();
            completed.TrySetResult(true);
        }, Config, r => TlsService.Start(r, options));

        using RawTlsStream client = RawTlsStream.Connect(port);
        client.Write("go"u8);
        byte[] buffer = new byte[1024];
        int total = 0;
        try
        {
            for (int n; (n = client.Read(buffer)) > 0;)
            {
                total += n;
            }
        }
        catch (IOException)
        {
            // a reset: the abort
        }

        Assert.True(completed.Task.Wait(5_000), "the handler never completed the writer");
        Assert.True(!client.CloseNotify, "a close_notify came after the abort");
        Assert.True(client.LastError != RawTlsStream.SslErrorSsl, $"the client met a record it couldn't decrypt after {total} bytes");
    }

    // A TLS pipe's cancel: what was flushed, then the TLS layer's end, a close_notify, then the TCP one, the FIN. Small: the
    // answer flushed, then the reader's cancel. Large: 8 MiB flushed to a client that reads late and slowly, and the writer's
    // cancel while that send is out, which goes on.
    private static void Cancelled(Mode mode, bool Large)
    {
        int size = Large ? PipeCompleteTests.Large : 5;
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = mode.KernelTx, KernelRx = mode.KernelRx };
        var cancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        (int port, _, _) = TestServer.StartConfigured(async connection =>
        {
            TlsSession session;
            try
            {
                session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
            }
            catch (IOException)
            {
                return;
            }
            await using var pipe = new TlsConnectionDualPipe(connection, session);
            ReadResult go = await pipe.Input.ReadAsync();
            pipe.Input.AdvanceTo(go.Buffer.End);

            byte[] chunk = new byte[64 * 1024];
            for (int sent = 0; sent < size;)
            {
                int n = Math.Min(chunk.Length, size - sent);
                pipe.Output.Write(chunk.AsSpan(0, n));
                sent += n;
            }

            if (!Large)
            {
                await pipe.Output.FlushAsync();
                pipe.Input.CancelPendingRead();
            }
            else
            {
                ValueTask<FlushResult> flush = pipe.Output.FlushAsync();   // out to a client that doesn't read yet
                await Task.Delay(200);
                pipe.Output.CancelPendingFlush();
                await flush;
            }
            cancelled.TrySetResult(true);
            while (!(await pipe.Input.ReadAsync()).IsCompleted)
            {
                // the reads end with the abort
            }
        }, Config, r => TlsService.Start(r, options));

        using RawTlsStream client = RawTlsStream.Connect(port);
        client.Write("go"u8);
        if (Large)
        {
            Thread.Sleep(500);
        }
        long total = 0;
        byte[] buffer = new byte[16 * 1024];
        for (int reads = 1; ; reads++)
        {
            int n = client.Read(buffer);
            if (n == 0)
            {
                break;
            }
            total += n;
            if (Large && reads % 4 == 0)
            {
                Thread.Sleep(1);
            }
        }

        Assert.True(cancelled.Task.Wait(5_000), "the handler never cancelled");
        Assert.Equal(size, total);
        Assert.True(client.CloseNotify, $"{total} of {size} bytes, then {(client.BareEof ? $"the end without a close_notify (SSL error {client.LastError})" : "nothing")}");
        Assert.True(client.FinFollows(3_000), "no FIN right after the close_notify");
    }

    // TcpConnection.Abort() is TCP's end alone: what was flushed, then a bare FIN, no close_notify and no reset.
    private static void DirectAbort(Mode mode)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = mode.KernelTx, KernelRx = mode.KernelRx };
        (int port, _, _) = TestServer.StartConfigured(async connection =>
        {
            TlsSession session;
            try
            {
                session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
            }
            catch (IOException)
            {
                return;
            }
            await using var pipe = new TlsConnectionDualPipe(connection, session);
            ReadResult go = await pipe.Input.ReadAsync();
            pipe.Input.AdvanceTo(go.Buffer.End);
            pipe.Output.Write("hello"u8);
            await pipe.Output.FlushAsync();
            connection.Abort();
            while (!(await pipe.Input.ReadAsync()).IsCompleted)
            {
                // the reads end with the abort
            }
        }, Config, r => TlsService.Start(r, options));

        using RawTlsStream client = RawTlsStream.Connect(port);
        client.Write("go"u8);
        long total = 0;
        byte[] buffer = new byte[1024];
        for (int n; (n = client.Read(buffer)) > 0;)
        {
            total += n;
        }

        Assert.Equal(5, total);
        Assert.True(!client.CloseNotify && client.BareEof, "a close_notify came after TcpConnection.Abort()");
        Assert.True(client.LastError != RawTlsStream.SslErrorSsl, "the client met a record it couldn't decrypt");
        Assert.True(client.FinFollows(3_000), "the end was a reset, not a FIN");
    }

    private sealed class ServerSide
    {
        public readonly TaskCompletionSource<(bool Tx, bool Rx)> Session = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<bool> Refused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<bool> Bye = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    // Reads the client's "go", writes the answer, the last 64 KiB of a large one unflushed, then ends the writing.
    private static Func<TcpConnection, Task> Handler(Mode mode, int size, bool appPattern, bool flushAll, ServerSide server)
        => async connection =>
        {
            IDuplexPipe pipe;
            TlsConnectionDualPipe? tlsPipe = null;
            if (mode.Tls)
            {
                TlsSession session;
                try
                {
                    session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
                }
                catch (IOException)
                {
                    return;   // the harness's readiness probe, which leaves without a handshake
                }
                server.Session.TrySetResult((session.KernelTx, session.KernelRx));
                tlsPipe = new TlsConnectionDualPipe(connection, session);
                pipe = tlsPipe;
            }
            else
            {
                pipe = new TcpConnectionDualPipe(connection);
            }

            try
            {
                ReadResult go = await pipe.Input.ReadAsync();
                if (go.Buffer.IsEmpty)
                {
                    return;   // the readiness probe, over TCP
                }
                pipe.Input.AdvanceTo(go.Buffer.End);
                if (!mode.Tls)
                {
                    server.Session.TrySetResult((false, false));
                }

                byte[] chunk = new byte[64 * 1024];
                for (int sent = 0; sent < size;)
                {
                    int n = Math.Min(chunk.Length, size - sent);
                    pipe.Output.Write(chunk.AsSpan(0, n));
                    sent += n;
                    if (sent % (1 << 20) == 0 && (flushAll || size - sent > chunk.Length))
                    {
                        await pipe.Output.FlushAsync();
                    }
                }
                if (flushAll)
                {
                    await pipe.Output.FlushAsync();
                }

                if (appPattern)
                {
                    await pipe.Input.CompleteAsync();
                    await pipe.Output.CompleteAsync();

                    // As an application that does a little more before it disposes: the close_notify's send is done by
                    // then, and the FIN waits for the reactor's next tick, where a second close_notify would get in.
                    await Task.Delay(20);
                    if (tlsPipe is not null)
                    {
                        await tlsPipe.DisposeAsync();
                        tlsPipe = null;
                    }
                    return;
                }

                pipe.Output.Complete();
                try
                {
                    pipe.Output.GetSpan();
                    server.Refused.TrySetResult(false);
                }
                catch (InvalidOperationException)
                {
                    server.Refused.TrySetResult(true);
                }

                var received = new StringBuilder();
                while (true)
                {
                    ReadResult read = await pipe.Input.ReadAsync();
                    foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                    {
                        received.Append(Encoding.ASCII.GetString(segment.Span));
                    }
                    pipe.Input.AdvanceTo(read.Buffer.End);
                    if (received.ToString().Contains("bye") || read.IsCompleted || read.IsCanceled)
                    {
                        break;
                    }
                }
                server.Bye.TrySetResult(received.ToString().Contains("bye"));
            }
            finally
            {
                if (tlsPipe is not null)
                {
                    await tlsPipe.DisposeAsync();
                }
            }
        };
}
