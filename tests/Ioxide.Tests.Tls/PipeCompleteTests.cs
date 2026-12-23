using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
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
/// the TLS pipe: one close_notify, then the FIN. A completion from another thread; one while a flush is out, whose end
/// waits for it; one when the socket has no room for more, where the kTLS alert waits on the ring for room; and a faulted
/// one, which ends with the FIN alone. Over TLS, the ends of the other layers: TcpConnection.Abort(), a bare FIN, also
/// after a completion that waits for a flush, and a TLS pipe's cancel, a close_notify after what was flushed, then the FIN.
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

            runner.Test($"pipe complete ({m.Name}): completing the writer sends what was written, unflushed, then {end}; the read side stays open, writing after it is refused, and a flush after it returns completed", () =>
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

            runner.Test($"pipe complete ({m.Name}): completing the writer from another thread sends what was written, unflushed, then {end}", () =>
            {
                FromAnotherThread(m);
            }, m.Skip, timeoutMs: 30_000);

            runner.Test($"pipe complete ({m.Name}): completed from another thread, the writer refuses writing at once, a flush after it returns completed, and a faulted Complete after it changes nothing: what was written, unflushed, then {end}", () =>
            {
                CompletedOnceFromAnotherThread(m, written: true);
            }, m.Skip, timeoutMs: 30_000);

            runner.Test($"pipe complete ({m.Name}): completed from another thread with nothing written, the writer refuses writing at once, a flush after it returns completed, and a faulted Complete after it changes nothing: then {end}", () =>
            {
                CompletedOnceFromAnotherThread(m, written: false);
            }, m.Skip, timeoutMs: 30_000);

            runner.Test($"pipe complete ({m.Name}): completing the writer while a flush of 8 MiB is out ends the writing after it: whole, then {end}", () =>
            {
                WhileFlushing(m, fromAnotherThread: false);
            }, m.Skip, timeoutMs: 60_000);

            runner.Test($"pipe complete ({m.Name}): completing the writer from another thread while a flush of 8 MiB is out: whole, then {end}", () =>
            {
                WhileFlushing(m, fromAnotherThread: true);
            }, m.Skip, timeoutMs: 60_000);

            runner.Test($"pipe complete ({m.Name}): completing the writer while the socket has no room for more: the answer whole, then {end}", () =>
            {
                NoRoom(m);
            }, m.Skip, timeoutMs: 30_000);

            runner.Test($"pipe complete ({m.Name}): a faulted completion sends what was flushed, drops what wasn't, and ends with the FIN alone{(m.Tls ? ", no close_notify" : "")}", () =>
            {
                Faulted(m, whileFlushing: false);
            }, m.Skip, timeoutMs: 30_000);

            runner.Test($"pipe complete ({m.Name}): a faulted completion while a flush of 8 MiB is out, then the pipe disposed once the flush is done: the flush goes on whole, then the FIN alone{(m.Tls ? ", no close_notify" : "")}", () =>
            {
                Faulted(m, whileFlushing: true);
            }, m.Skip, timeoutMs: 60_000);

            runner.Test($"pipe cancel ({m.Name}): the client's close, with a flush of 8 MiB the kernel holds, lets go of that flush at once, and a cancel after it throws nothing", () =>
            {
                CancelClosed(m);
            }, m.Skip, timeoutMs: 30_000);

            runner.Test($"pipe cancel ({m.Name}): TcpConnection.Abort() with SendTimeoutMs 0 and a flush of 8 MiB to a client that reads nothing yet releases the handler at once; the connection stays, and the client gets it whole, then {(m.Tls ? "a bare FIN" : "the FIN")}", () =>
            {
                ReleasedByAbort(m);
            }, m.Skip, timeoutMs: 60_000);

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

                runner.Test($"pipe dispose ({m.Name}): another task disposes the pipe while its handler waits in a read: what was flushed, then a close_notify, then the FIN, and the read ends at once", () =>
                {
                    DisposedUnderParkedRead(m);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe complete ({m.Name}): completing the writer while a flush of 8 MiB is out, then TcpConnection.Abort(): the flush goes on whole, then a bare FIN", () =>
                {
                    EndedWhileFlushing(m, cancel: false);
                }, m.Skip, timeoutMs: 60_000);

                runner.Test($"pipe cancel ({m.Name}): completing the writer while a flush of 8 MiB is out, then the pipe's cancel: the flush goes on whole, then one close_notify, then the FIN", () =>
                {
                    EndedWhileFlushing(m, cancel: true);
                }, m.Skip, timeoutMs: 60_000);

                runner.Test($"pipe cancel ({m.Name}): TcpConnection.Abort(), then the pipe disposed at once on the reactor's thread, ahead of the abort: what was flushed, then a close_notify, then the FIN", () =>
                {
                    AbortThenDispose(m);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe complete ({m.Name}): a read parked, completing the writer while a flush of 8 MiB is out, then the pipe disposed: whole, then a close_notify, then the FIN", () =>
                {
                    ParkedRead(m, unflushedOnly: false);
                }, m.Skip, timeoutMs: 60_000);

                runner.Test($"pipe complete ({m.Name}): a read parked, 64 KiB written and not flushed, completing the writer, then the pipe disposed at once: the 64 KiB, then a close_notify, then the FIN", () =>
                {
                    ParkedRead(m, unflushedOnly: true);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe complete ({m.Name}): completing the writer from another thread, overtaken by the pipe's dispose on the reactor's thread: one close_notify, then the FIN", () =>
                {
                    OvertakenByDispose(m);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe complete ({m.Name}): a read parked, 5 bytes not flushed, the writer completed from another thread and overtaken by the pipe's dispose: the 5 bytes, then a close_notify, then the FIN", () =>
                {
                    OvertakenParkedUnflushed(m);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe complete ({m.Name}): a read parked, 64 KiB flushed from another thread and not awaited, then the pipe disposed before the reactor sends it: the 64 KiB, then a close_notify, then the FIN", () =>
                {
                    QueuedFlushThenDispose(m);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe complete ({m.Name}): a read parked, 4 bytes not flushed, the writer completed with a fault from another thread and overtaken by the pipe's dispose: what was flushed, then the FIN alone, no close_notify", () =>
                {
                    OvertakenFaulted(m);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe complete ({m.Name}): 2 MiB not flushed, completed, the handler returned: a client reading 16 KiB every 25 ms with ReadTimeoutMs 1 s gets it all, then a close_notify", () =>
                {
                    TailOnReadClock(m);
                }, m.Skip, timeoutMs: 30_000);
            }

            // Where the close_notify waits on the ring for room: BoringSSL's, a few bytes of a send of its own, a socket takes
            // into its last segment whatever its send buffer.
            if (m.KernelTx)
            {
                runner.Test($"pipe complete ({m.Name}): completing the writer with the socket out of room and a client that reads nothing, then returning: the close_notify's wait for room is on the read clock, and the connection goes once ReadTimeoutMs is up", () =>
                {
                    ClockedEnd(m);
                }, m.Skip, timeoutMs: 30_000);

                runner.Test($"pipe complete ({m.Name}): a connection whose close_notify waits on the ring for room keeps its descriptor though the client closes first, until the alert is out: the answer whole, then the close_notify, then the FIN", () =>
                {
                    DescriptorHeld(m);
                }, m.Skip, timeoutMs: 30_000);
            }
        }
    }

    // As OvertakenByDispose, with a read parked, which the pipe's dispose ends, and 5 bytes not flushed: the dispose
    // completes the writer itself, ahead of the posted Complete, so the bytes go before the read side ends the connection.
    private static void OvertakenParkedUnflushed(Mode mode)
    {
        Ending ending = Serve(mode, async (pipe, _, _) =>
        {
            Task<ReadResult> parked = pipe.Input.ReadAsync().AsTask();   // the pipe's dispose ends it
            pipe.Output.Write("hello"u8);   // not flushed: the completion carries it out
            Task.Run(() => pipe.Output.Complete()).Wait();   // posted behind this pass, whose dispose (Serve) comes first
            Assert.True(!parked.IsCompleted, "the read was over before the pipe's dispose");
            await Task.CompletedTask;
        }, large: false);
        Assert.True(!ending.CloseNotify || ending.Total == 5,
            $"a close_notify after {ending.Total} of the 5 bytes written: a truncated answer certified whole");
        Assert.Equal(5, ending.Total);
        AssertEnd(mode, ending, closeNotify: true);
    }

    // A flush asked for on another thread and not awaited waits in the reactor's queue for its next pass. The pipe's
    // dispose, in this one, ends the writing behind it, and its read side then ends the connection for the parked read.
    private static void QueuedFlushThenDispose(Mode mode)
    {
        const int Size = 64 * 1024;
        Ending ending = Serve(mode, async (pipe, _, _) =>
        {
            Task<ReadResult> parked = pipe.Input.ReadAsync().AsTask();   // the pipe's dispose ends it
            WriteAnswer(pipe.Output, Size);
            Task.Run(() => { _ = pipe.Output.FlushAsync(); }).Wait();   // queued behind this pass, whose dispose (Serve) comes first
            Assert.True(!parked.IsCompleted, "the read was over before the pipe's dispose");
            await Task.CompletedTask;
        }, large: false);
        Assert.True(!ending.CloseNotify || ending.Total == Size,
            $"a close_notify after {ending.Total} of the {Size} bytes flushed: a truncated answer certified whole");
        Assert.Equal(Size, ending.Total);
        AssertEnd(mode, ending, closeNotify: true);
    }

    // As OvertakenParkedUnflushed, the completion faulted: the dispose runs the posted end with its fault, so the bytes not
    // flushed are dropped and no close_notify dresses the answer up as whole.
    private static void OvertakenFaulted(Mode mode)
    {
        Ending ending = Serve(mode, async (pipe, _, _) =>
        {
            Task<ReadResult> parked = pipe.Input.ReadAsync().AsTask();   // the pipe's dispose ends it
            pipe.Output.Write("answer"u8);
            await pipe.Output.FlushAsync();
            pipe.Output.Write("junk"u8);   // not flushed: the faulted completion drops it
            Task.Run(() => pipe.Output.Complete(new InvalidOperationException("the response failed"))).Wait();   // overtaken, as above
            Assert.True(!parked.IsCompleted, "the read was over before the pipe's dispose");
        }, large: false);
        Assert.Equal(6, ending.Total);
        AssertEnd(mode, ending, closeNotify: false);
    }

    // Complete from another thread completes the writer there and then, though its end waits for the reactor, which is in
    // this pass: a write after it is refused, a flush after it returns completed at once, and a second Complete, faulted, is
    // a Complete after the first, which wins. With nothing written, no flush of the completion's is out to refuse the write
    // for the writer.
    private static void CompletedOnceFromAnotherThread(Mode mode, bool written)
    {
        Ending ending = Serve(mode, async (pipe, _, _) =>
        {
            if (written)
            {
                pipe.Output.Write("hello"u8);   // not flushed: the completion carries it out
            }
            bool refused = false;
            string flushed = "";
            Task.Run(() =>
            {
                pipe.Output.Complete();
                try
                {
                    pipe.Output.GetSpan();
                }
                catch (InvalidOperationException)
                {
                    refused = true;
                }
                try
                {
                    ValueTask<FlushResult> flush = pipe.Output.FlushAsync();
                    flushed = !flush.IsCompletedSuccessfully ? "it waits" : flush.Result.IsCompleted ? "completed" : "not completed";
                }
                catch (Exception e)
                {
                    flushed = $"it threw {e.GetType().Name}: {e.Message}";
                }
                pipe.Output.Complete(new InvalidOperationException("after the answer was complete"));
            }).Wait();
            Assert.True(refused, "a write after Complete, on the thread that completed it, was not refused");
            Assert.True(flushed == "completed", $"a flush after Complete, on the thread that completed it, didn't return completed at once: {flushed}");
            await Task.CompletedTask;
        }, large: false);
        Assert.Equal(written ? 5 : 0, ending.Total);
        AssertEnd(mode, ending, closeNotify: mode.Tls);
    }

    // What the writer still held at Complete goes with the close_notify, a send of its own: its progress restarts the read
    // clock, which would otherwise cut a slow reader ReadTimeoutMs after the send began.
    private static void TailOnReadClock(Mode mode)
    {
        const int Tail = 2 << 20;
        Ending ending = Serve(mode, (pipe, connection, _) =>
        {
            TcpSockets.SetSendBuffer(connection.ClientFd, 4096);
            WriteAnswer(pipe.Output, Tail);   // none of it flushed: the completion carries it out
            pipe.Output.Complete();
            return Task.CompletedTask;
        }, large: false, receiveBuffer: 64 * 1024, config: Config with { Tcp = Config.Tcp! with { ReadTimeoutMs = 1_000 } },
        clientSide: client => client.DrainPaced(16 * 1024, 25));
        Assert.Equal(Tail, ending.Total);
        AssertEnd(mode, ending, closeNotify: true);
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
                Assert.True(server.Refused.Task.Wait(5_000) && server.Refused.Task.Result, "writing after Complete was not refused by the writer");
                Assert.True(server.FlushAfter.Task.Wait(5_000), "the flush after Complete never returned");
                Assert.Equal("completed", server.FlushAfter.Task.Result);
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
            await new ReactorSwitch(connection.Reactor);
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

    // Another task disposes the pipe while its handler waits in a read, and the handler leaves the dispose to it. Ending the
    // read side wakes that read inline, so the handler returns, and is let go, inside the dispose: the close_notify must be
    // queued by then, or the release's FIN goes first. Under kTLS receive nothing else ends that read before the client does.
    private static void DisposedUnderParkedRead(Mode mode)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = mode.KernelTx, KernelRx = mode.KernelRx };
        var disposed = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        var readEnded = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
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
            var pipe = new TlsConnectionDualPipe(connection, session);
            ReadResult go = await pipe.Input.ReadAsync();
            pipe.Input.AdvanceTo(go.Buffer.End);
            pipe.Output.Write("hello"u8);
            await pipe.Output.FlushAsync();

            ValueTask<ReadResult> read = pipe.Input.ReadAsync();   // the client sends nothing more
            bool parked = !read.IsCompleted;
            disposed.TrySetResult(Task.Run(async () => await pipe.DisposeAsync()));   // reaches the reactor behind this pass
            string how;
            try
            {
                how = (await read).IsCompleted ? "ended" : "returned unended";
            }
            catch (Exception e)
            {
                how = e.GetType().Name;
            }
            readEnded.TrySetResult(parked ? how : "over before the dispose");
        }, Config, r => TlsService.Start(r, options));

        using RawTlsStream client = RawTlsStream.Connect(port);
        client.Write("go"u8);
        long total = 0;
        byte[] buffer = new byte[1024];
        for (int n; (n = client.Read(buffer)) > 0;)
        {
            total += n;
        }

        Assert.True(disposed.Task.Wait(5_000) && disposed.Task.Result.Wait(5_000), "the pipe's dispose never finished");
        Assert.True(readEnded.Task.Wait(2_000), "the handler's read was still parked after the pipe's dispose");
        Assert.Equal("ended", readEnded.Task.Result);
        Assert.Equal(5, total);
        Assert.True(client.CloseNotify, $"{total} bytes, then {(client.BareEof ? $"the end without a close_notify (SSL error {client.LastError})" : "nothing")}");
        Assert.True(client.LastError != RawTlsStream.SslErrorSsl, "the client met a record it couldn't decrypt");
        Assert.True(client.FinFollows(3_000), "no FIN right after the close_notify");
    }

    // Complete from a thread-pool thread, which posts the end to the reactor: the 5 bytes written and not flushed go out,
    // then the end. The handler returns at once, on the thread pool: its release and the pipe's dispose are posted behind the end.
    private static void FromAnotherThread(Mode mode)
    {
        Ending ending = Serve(mode, async (pipe, _, _) =>
        {
            pipe.Output.Write("hello"u8);
            await Task.Run(() => pipe.Output.Complete());
        }, large: false, endsOnPool: true);
        Assert.Equal(5, ending.Total);
        AssertEnd(mode, ending, closeNotify: mode.Tls);
    }

    // 8 MiB flushed to a client that reads late, so the flush is out when the writer is completed, on the reactor or from
    // another thread; then the flush is awaited and the pipe disposed. The end waits for the flush: the answer whole, then
    // the close_notify, which BoringSSL can only stage once the slab is free, then the FIN.
    private static void WhileFlushing(Mode mode, bool fromAnotherThread)
    {
        Ending ending = Serve(mode, async (pipe, _, _) =>
        {
            WriteAnswer(pipe.Output, Large);
            ValueTask<FlushResult> flush = pipe.Output.FlushAsync();
            if (fromAnotherThread)
            {
                await Task.Run(() => pipe.Output.Complete());
            }
            else
            {
                pipe.Output.Complete();
            }
            await flush;
        }, large: true);
        Assert.Equal(Large, ending.Total);
        AssertEnd(mode, ending, closeNotify: mode.Tls);
    }

    // What the kTLS alert's send is on the ring for: a socket with no room. The answer is flushed into a socket that
    // takes it at once, as its send buffer holds it, and keeps most of it unsent, as the client reads nothing yet and its
    // receive buffer is small; then the socket's send buffer is cut below what it holds, and the writer completed. The
    // kernel takes no TLS record then, and the alert waits for room on the ring, where a send that doesn't wait would
    // fail and leave a bare FIN. BoringSSL's close_notify, a few bytes sent by the connection's flush, and TCP's FIN go
    // behind what the socket holds. The client reads once the writer is completed.
    private static void NoRoom(Mode mode)
    {
        var turn = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        Ending ending = Serve(mode, async (pipe, connection, drained) =>
        {
            if (TcpSockets.SendBuffer(connection.ClientFd) < 2 * Unsent)
            {
                turn.TrySetResult(false);
                return;
            }
            WriteAnswer(pipe.Output, Unsent);
            await pipe.Output.FlushAsync();
            TcpSockets.SetSendBuffer(connection.ClientFd, 4096);
            pipe.Output.Complete();
            turn.TrySetResult(true);
            await drained;   // the connection stays the handler's until the client has read to the end
        }, large: false, turn.Task, receiveBuffer: 64 * 1024);

        if (!turn.Task.Result)
        {
            throw new SkipException(NoRoomHere);
        }
        Assert.Equal(Unsent, ending.Total);
        AssertEnd(mode, ending, closeNotify: mode.Tls);
    }

    // A faulted completion: what was flushed goes, whole, a flush still out included; what was written and not flushed is
    // dropped; then the FIN alone, no close_notify, which would pass the answer off as whole. The pipe is disposed right
    // after, or once the flush is awaited.
    private static void Faulted(Mode mode, bool whileFlushing)
    {
        Ending ending = Serve(mode, async (pipe, _, _) =>
        {
            if (whileFlushing)
            {
                WriteAnswer(pipe.Output, Large);
                ValueTask<FlushResult> flush = pipe.Output.FlushAsync();
                pipe.Output.Complete(new InvalidOperationException("the response failed"));
                await flush;
            }
            else
            {
                pipe.Output.Write("answer"u8);
                await pipe.Output.FlushAsync();
                pipe.Output.Write("junk"u8);
                pipe.Output.Complete(new InvalidOperationException("the response failed"));
            }
        }, large: whileFlushing);
        Assert.Equal(whileFlushing ? Large : 6, ending.Total);
        AssertEnd(mode, ending, closeNotify: false);
    }

    // The writer completed while a flush of 8 MiB is out, so its end waits for the flush; then, before the flush is
    // done, TCP's end, TcpConnection.Abort(), which leaves the TLS layer's close_notify out, the completion's included,
    // or the TLS pipe's cancel, which ends TLS first: one close_notify, the completion's, after the flush.
    private static void EndedWhileFlushing(Mode mode, bool cancel)
    {
        Ending ending = Serve(mode, async (pipe, connection, _) =>
        {
            WriteAnswer(pipe.Output, Large);
            ValueTask<FlushResult> flush = pipe.Output.FlushAsync();
            pipe.Output.Complete();
            if (cancel)
            {
                pipe.Input.CancelPendingRead();
            }
            else
            {
                connection.Abort();
            }
            await flush;
        }, large: true);
        Assert.Equal(Large, ending.Total);
        AssertEnd(mode, ending, closeNotify: cancel);
    }

    // The close_notify's send has a clock too. The answer fills a socket the client reads nothing from, as in NoRoom, the
    // writer is completed, and the handler returns. The alert then waits on the ring for room; ReadTimeoutMs, 1 s here,
    // runs from its send, as it runs from a FIN, so the connection goes.
    private static void ClockedEnd(Mode mode)
    {
        var returned = new TaskCompletionSource<Reactor?>(TaskCreationOptions.RunContinuationsAsynchronously);
        Serve(mode, async (pipe, connection, _) =>
        {
            if (TcpSockets.SendBuffer(connection.ClientFd) < 2 * Unsent)
            {
                returned.TrySetResult(null);
                return;
            }
            WriteAnswer(pipe.Output, Unsent);
            await pipe.Output.FlushAsync();
            TcpSockets.SetSendBuffer(connection.ClientFd, 4096);
            pipe.Output.Complete();
            returned.TrySetResult(connection.Reactor);
        }, large: false, receiveBuffer: 64 * 1024, config: Config with { Tcp = Config.Tcp! with { ReadTimeoutMs = 1_000, SendTimeoutMs = 0 } },
        clientSide: _ =>
        {
            Assert.True(returned.Task.Wait(10_000), "the handler never completed its writer");
            if (returned.Task.Result is { } reactor)
            {
                Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 5_000),
                    "the connection was still held 5 s after its handler returned, its close_notify waiting for room");
            }
            return default;
        });
        if (returned.Task.Result is null)
        {
            throw new SkipException(NoRoomHere);
        }
    }

    // The client sends "go", then its FIN, and reads nothing. The handler's flush of 8 MiB waits on it; the client's FIN
    // ends the connection for the handler with that send still in the kernel, which lets go of the flush at once.
    private static void CancelClosed(Mode mode)
    {
        Serve(mode, async (pipe, connection, _) =>
        {
            WriteAnswer(pipe.Output, Large);
            Task<FlushResult> flush = pipe.Output.FlushAsync().AsTask();
            var clock = Stopwatch.StartNew();
            while (!connection.IsClosed && clock.ElapsedMilliseconds < 5_000)
            {
                await Task.Delay(5);
            }
            Assert.True(connection.IsClosed, "the client's FIN never ended the connection");
            clock.Restart();
            Assert.True(await Task.WhenAny(flush, Task.Delay(1_000)) == flush, $"the flush still waited {clock.ElapsedMilliseconds} ms after the client's close");
            pipe.Output.CancelPendingFlush();
        }, large: false, clientSide: client =>
        {
            Thread.Sleep(300);   // past the server's handshake and handoff, which a FIN right after the Finished can cut short
            client.HalfClose();
            return default;
        });
    }

    // TcpConnection.Abort() with SendTimeoutMs 0, a flush of 8 MiB out to a client that reads nothing yet: the abort lets
    // go of the flush at once, so the handler goes on and returns, and the send goes on in the kernel. The connection stays
    // until the client reads, which gets it all, then the FIN alone.
    private static void ReleasedByAbort(Mode mode)
    {
        var released = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        Ending ending = Serve(mode, async (pipe, connection, _) =>
        {
            WriteAnswer(pipe.Output, Large);
            ValueTask<FlushResult> flush = pipe.Output.FlushAsync();
            var clock = Stopwatch.StartNew();
            connection.Abort();
            await flush;
            released.TrySetResult(clock.ElapsedMilliseconds);
        }, large: true, released.Task, config: Config with { Tcp = Config.Tcp! with { SendTimeoutMs = 0 } });
        Assert.True(released.Task.Result < 1_000, $"the flush let the handler go {released.Task.Result} ms after the abort");
        Assert.Equal(Large, ending.Total);
        AssertEnd(mode, ending, closeNotify: false);
    }

    // TcpConnection.Abort() is posted, and the reactor makes it on its next pass. The pipe disposed at once, on the
    // reactor's thread (Serve), comes first: its writer's completion sends the close_notify, and the client gets what was
    // flushed, the close_notify, then the FIN, which the abort leaves as it is.
    private static void AbortThenDispose(Mode mode)
    {
        Ending ending = Serve(mode, async (pipe, connection, _) =>
        {
            pipe.Output.Write("hello"u8);
            await pipe.Output.FlushAsync();
            connection.Abort();
        }, large: false);
        Assert.Equal(5, ending.Total);
        AssertEnd(mode, ending, closeNotify: true);
    }

    // A read parked on the pipe, as a handler's read loop leaves one; the writer completed, with a flush of 8 MiB out or
    // with 64 KiB not flushed, so its end waits for a flush; then the pipe disposed, which marks the connection closed to
    // end that read. That is no TCP abort: the close_notify the completion queued still goes, then the FIN.
    private static void ParkedRead(Mode mode, bool unflushedOnly)
    {
        Ending ending = Serve(mode, async (pipe, _, _) =>
        {
            Task<ReadResult> parked = pipe.Input.ReadAsync().AsTask();   // the pipe's dispose ends it
            if (unflushedOnly)
            {
                WriteAnswer(pipe.Output, 64 * 1024);
                pipe.Output.Complete();
            }
            else
            {
                WriteAnswer(pipe.Output, Large);
                ValueTask<FlushResult> flush = pipe.Output.FlushAsync();
                pipe.Output.Complete();
                await flush;
            }
            Assert.True(!parked.IsCompleted, "the read was over before the pipe's dispose");
        }, large: !unflushedOnly);
        Assert.Equal(unflushedOnly ? 64 * 1024 : Large, ending.Total);
        AssertEnd(mode, ending, closeNotify: true);
    }

    // Complete from another thread posts the end to the reactor. A pipe disposed on the reactor's thread before that runs,
    // as by a handler disposing while another thread completes, completes the writer itself; the end posted then sends
    // nothing more. One close_notify, then the FIN.
    private static void OvertakenByDispose(Mode mode)
    {
        Ending ending = Serve(mode, async (pipe, _, _) =>
        {
            pipe.Output.Write("hello"u8);
            await pipe.Output.FlushAsync();
            Task.Run(() => pipe.Output.Complete()).Wait();   // posted behind this pass, whose dispose (Serve) comes first
        }, large: false);
        Assert.Equal(5, ending.Total);
        AssertEnd(mode, ending, closeNotify: true);
    }

    // The alert's send on the ring keeps the connection's descriptor. The answer fills a socket the client reads nothing
    // from, as in NoRoom, the writer is completed, and the handler returns; then the client's FIN ends the recv, whose
    // teardown would recycle the connection and close its descriptor. It waits for the alert: the connection is in the
    // same life 300 ms on, and goes once the client has read it all, the alert out.
    private static void DescriptorHeld(Mode mode)
    {
        var returned = new TaskCompletionSource<(TlsConnectionDualPipe Pipe, TcpConnection Connection)?>(TaskCreationOptions.RunContinuationsAsynchronously);
        Ending ending = Serve(mode, async (pipe, connection, _) =>
        {
            if (TcpSockets.SendBuffer(connection.ClientFd) < 2 * Unsent)
            {
                returned.TrySetResult(null);
                return;
            }
            WriteAnswer(pipe.Output, Unsent);
            await pipe.Output.FlushAsync();
            TcpSockets.SetSendBuffer(connection.ClientFd, 4096);
            pipe.Output.Complete();
            returned.TrySetResult(((TlsConnectionDualPipe)pipe, connection));
        }, large: false, receiveBuffer: 64 * 1024, clientSide: client =>
        {
            Assert.True(returned.Task.Wait(10_000), "the handler never completed its writer");
            if (returned.Task.Result is not ({ } pipe, { } connection))
            {
                return default;
            }
            client.HalfClose();
            // Once the reactor has the client's FIN, its teardown has recycled the connection or waits for the alert.
            Assert.True(SpinWait.SpinUntil(() => !pipe.IsValid() || CloseAfterSendOf(connection), 5_000), "the client's FIN never reached the connection");
            Assert.True(pipe.IsValid(), "the connection was recycled, its descriptor closed, with its close_notify still on the ring");
            Ending ending = client.Drain(slow: false);
            Assert.True(SpinWait.SpinUntil(() => !pipe.IsValid(), 5_000), "the connection was never let go once its close_notify was out");
            return ending;
        });
        if (returned.Task.Result is null)
        {
            throw new SkipException(NoRoomHere);
        }
        Assert.Equal(Unsent, ending.Total);
        AssertEnd(mode, ending, closeNotify: true);
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "CloseAfterSend")]
    private static extern ref bool CloseAfterSendOf(TcpConnection conn);

    // What fills a socket that the client doesn't read from, and that the socket's send buffer holds twice over.
    private const int Unsent = 512 * 1024;

    private static readonly string NoRoomHere = $"a loopback socket's send buffer holds less than {2 * Unsent} bytes here";

    // What the client saw: the bytes, then how the connection ended. Fin: over TLS, the FIN right after the close_notify,
    // with nothing in between, or a FIN rather than a reset after a bare end; over TCP, a FIN rather than a reset.
    private readonly record struct Ending(long Total, bool CloseNotify, bool BareEof, int SslError, bool Fin);

    // Over TLS a close_notify then the FIN, or the FIN alone, and no record the client can't decrypt; over TCP the FIN.
    private static void AssertEnd(Mode mode, Ending ending, bool closeNotify)
    {
        if (mode.Tls)
        {
            Assert.True(ending.CloseNotify == closeNotify, closeNotify
                ? $"{ending.Total} bytes, then the end without a close_notify (SSL error {ending.SslError})"
                : $"{ending.Total} bytes, then a close_notify");
            Assert.True(ending.SslError != RawTlsStream.SslErrorSsl, $"the client met a record it couldn't decrypt after {ending.Total} bytes");
        }
        Assert.True(ending.Fin, mode.Tls && closeNotify ? "no FIN right after the close_notify" : "the end was not a FIN");
    }

    // One connection. The handler opens the pipe, reads the client's "go" and plays its part, which is handed a task that
    // completes once the client is done; what it throws fails the case. The client sends "go", then plays its own part if
    // it has one; otherwise it waits for its turn if it has one, or else lets a large answer fill the server's send buffer
    // first, and reads to the end, slowly for a large answer.
    private static Ending Serve(Mode mode, Func<IDuplexPipe, TcpConnection, Task, Task> part, bool large, Task? turn = null,
        int receiveBuffer = 0, ServerConfig? config = null, Func<Client, Ending>? clientSide = null, bool endsOnPool = false)
    {
        Action<Reactor>? onStart = null;
        if (mode.Tls)
        {
            (string certPath, string keyPath) = TestCert.Ensure();
            var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = mode.KernelTx, KernelRx = mode.KernelRx };
            onStart = r => TlsService.Start(r, options);
        }

        var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var outcome = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        (int port, _, _) = TestServer.StartConfigured(async connection =>
        {
            TlsConnectionDualPipe? tlsPipe = null;
            try
            {
                IDuplexPipe pipe;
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
                    tlsPipe = new TlsConnectionDualPipe(connection, session);
                    pipe = tlsPipe;
                    if (session.KernelTx != mode.KernelTx || session.KernelRx != mode.KernelRx)
                    {
                        throw new InvalidOperationException($"the session is kTLS send {session.KernelTx}, receive {session.KernelRx}, not what the case is for");
                    }
                }
                else
                {
                    pipe = new TcpConnectionDualPipe(connection);
                }

                ReadResult go = await pipe.Input.ReadAsync();
                if (go.Buffer.IsEmpty)
                {
                    return;   // the readiness probe, over TCP
                }
                pipe.Input.AdvanceTo(go.Buffer.End);
                // Forced here, in the handler itself: after a part that hopped and is over already it would still be on its reactor.
                await part(pipe, connection, drained.Task).ConfigureAwait(endsOnPool ? ConfigureAwaitOptions.ForceYielding : ConfigureAwaitOptions.None);
                outcome.TrySetResult(null);
            }
            catch (Exception e)
            {
                outcome.TrySetResult(e);
            }
            finally
            {
                if (tlsPipe is not null)
                {
                    await tlsPipe.DisposeAsync();
                }
            }
        }, config ?? Config, onStart);

        Ending ending;
        using (var client = new Client(mode, port, receiveBuffer))
        {
            client.Write("go"u8);
            if (clientSide is not null)
            {
                ending = clientSide(client);
                drained.TrySetResult();
                Assert.True(outcome.Task.Wait(10_000), "the handler never got through its part");
                Assert.True(outcome.Task.Result is null, $"the handler failed: {outcome.Task.Result}");
                return ending;
            }
            if (turn is not null)
            {
                Task.WaitAny([turn, outcome.Task], 10_000);
                Assert.True(turn.IsCompleted || outcome.Task.IsCompleted, "the handler never gave the client its turn");
            }
            else if (large)
            {
                Thread.Sleep(300);   // the server's send buffer fills meanwhile, and its flush stays out
            }
            ending = outcome.Task is { IsCompleted: true, Result: not null } ? default : client.Drain(slow: large);
            drained.TrySetResult();
            Assert.True(outcome.Task.Wait(10_000), "the handler never got through its part");
        }
        Assert.True(outcome.Task.Result is null, $"the handler failed: {outcome.Task.Result}");
        return ending;
    }

    private static void WriteAnswer(PipeWriter output, int size)
    {
        byte[] chunk = new byte[64 * 1024];
        for (int sent = 0; sent < size; sent += chunk.Length)
        {
            output.Write(chunk.AsSpan(0, Math.Min(chunk.Length, size - sent)));
        }
    }

    // The client of the cases above, over TCP or TLS.
    private sealed class Client : IDisposable
    {
        private readonly Socket _socket;
        private readonly RawTlsStream? _tls;

        public Client(Mode mode, int port, int receiveBuffer)
        {
            if (mode.Tls)
            {
                _tls = RawTlsStream.Connect(port, receiveBuffer: receiveBuffer);
                _socket = _tls.Socket;
                return;
            }
            _socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            if (receiveBuffer > 0)
            {
                _socket.ReceiveBufferSize = receiveBuffer;
            }
            _socket.Connect(IPAddress.Loopback, port);
        }

        public void Write(ReadOnlySpan<byte> bytes)
        {
            if (_tls is not null)
            {
                _tls.Write(bytes);
            }
            else
            {
                _socket.Send(bytes);
            }
        }

        // Reads to the end, a slow reader if asked.
        // The client's FIN: it sends no more, and reads on.
        public void HalfClose() => _socket.Shutdown(SocketShutdown.Send);

        public Ending Drain(bool slow)
        {
            _socket.ReceiveTimeout = 20_000;
            byte[] buffer = new byte[16 * 1024];
            long total = 0;
            for (int reads = 1; ; reads++)
            {
                int n;
                if (_tls is not null)
                {
                    n = _tls.Read(buffer);
                }
                else
                {
                    try
                    {
                        n = _socket.Receive(buffer);
                    }
                    catch (SocketException)
                    {
                        return new Ending(total, false, false, 0, Fin: false);   // a reset, or nothing for 20 s
                    }
                }
                if (n == 0)
                {
                    break;
                }
                total += n;
                if (slow && reads % 4 == 0)
                {
                    Thread.Sleep(1);
                }
            }
            if (_tls is null)
            {
                return new Ending(total, false, false, 0, Fin: true);   // the read above returned 0: the FIN
            }
            return new Ending(total, _tls.CloseNotify, _tls.BareEof, _tls.LastError, _tls.FinFollows(3_000));
        }

        // Reads to the end, chunk bytes at most per read, with a pause after each.
        public Ending DrainPaced(int chunk, int delayMs)
        {
            _socket.ReceiveTimeout = 20_000;
            byte[] buffer = new byte[chunk];
            long total = 0;
            while (true)
            {
                int n;
                try
                {
                    n = _tls is not null ? _tls.Read(buffer) : _socket.Receive(buffer);
                }
                catch (Exception)
                {
                    return new Ending(total, false, true, _tls?.LastError ?? 0, Fin: false);
                }
                if (n == 0)
                {
                    break;
                }
                total += n;
                Thread.Sleep(delayMs);
            }
            if (_tls is null)
            {
                return new Ending(total, false, false, 0, Fin: true);
            }
            return new Ending(total, _tls.CloseNotify, _tls.BareEof, _tls.LastError, _tls.FinFollows(3_000));
        }

        public void Dispose()
        {
            if (_tls is not null)
            {
                _tls.Dispose();
            }
            else
            {
                _socket.Dispose();
            }
        }
    }

    private sealed class ServerSide
    {
        public readonly TaskCompletionSource<(bool Tx, bool Rx)> Session = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<bool> Refused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<bool> Bye = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource<string> FlushAfter = new(TaskCreationOptions.RunContinuationsAsynchronously);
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
                catch (InvalidOperationException e)
                {
                    // The writer's own refusal: the connection refuses as well while the completion's flush is out.
                    server.Refused.TrySetResult(!e.Message.Contains("flush is in progress", StringComparison.Ordinal));
                }

                // A flush after it sends nothing and doesn't throw, under BoringSSL as under kTLS: a Pipe's writer doesn't
                // throw there either. Completed, where a Pipe's reports its reader.
                try
                {
                    FlushResult after = await pipe.Output.FlushAsync();
                    server.FlushAfter.TrySetResult(after.IsCompleted ? "completed" : "not completed");
                }
                catch (Exception e)
                {
                    server.FlushAfter.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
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
