using System.Buffers;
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
/// TLS connections that change reactors (<see cref="TcpOptions.Rebalance"/>): the session goes along, whoever decrypts,
/// encrypts or frees it does so on the reactor its connection is on, and a handshake is over before any of it.
/// </summary>
internal static class TlsMoveTests
{
    public static void Register(Runner runner, bool ktls)
    {
        (string Name, Func<TlsOptions> Options, bool Skip)[] modes =
        [
            ("BoringSSL", () => Options(), false),
            ("kTLS send", () => Options(kernelTx: true), !ktls),
            ("kTLS both ways", () => Options(kernelTx: true, kernelRx: true), !ktls),
        ];
        (string Name, Func<TlsService, TcpConnection, Task> Handle)[] handlers = [("pipes", Pipes), ("the raw session", Raw)];

        foreach ((string mode, Func<TlsOptions> options, bool skip) in modes)
        {
            foreach ((string how, Func<TlsService, TcpConnection, Task> handle) in handlers)
            {
                RegisterEcho(runner, $"{mode}, {how}", options, handle, MoveFleet.Shared(), skip);
            }
            RegisterEcho(runner, $"{mode}, {"pipes"}, a ring per connection", options, Pipes, MoveFleet.Incremental(size: 2048), skip || !TestServer.KernelAtLeast(6, 12));
            RegisterOne(runner, mode, options, skip);
            RegisterQueuedCloseNotify(runner, mode, options, skip);
        }
        RegisterOffReactor(runner);
        RegisterOvertakenComplete(runner, ktls);
        RegisterHandshake(runner);
    }

    private static void RegisterEcho(Runner runner, string name, Func<TlsOptions> options, Func<TlsService, TcpConnection, Task> handle,
        ServerConfig config, bool skip)
    {
        runner.Test($"tls move: every byte comes back, from connections moved all the time, their handshakes included ({name})", () =>
        {
            var services = new TlsService[3];
            using var fleet = new MoveFleet(3, conn => handle(services[Reactor.Current!.ShardIndex], conn), config,
                (i, reactor) => services[i] = TlsService.Start(reactor, options()));
            using var shuffle = new Moves.Shuffle(fleet.Reactors);

            // Connection after connection, so handshakes are going on throughout.
            Task[] clients = Enumerable.Range(0, 6).Select(id => Task.Run(() =>
            {
                for (int n = 0; n < 6; n++)
                {
                    Echo(fleet.Port, (id * 100) + n, 250_000);
                }
            })).ToArray();
            Assert.True(Task.WaitAll(clients, 90_000), "a client never got all it sent back");
            Assert.True(shuffle.Made > 20, $"only {shuffle.Made} moves were made");
        }, skip);
    }

    private static void RegisterOne(Runner runner, string mode, Func<TlsOptions> options, bool skip)
    {
        runner.Test($"tls move: a session goes along with its connection, there and back, and ends with a close_notify ({mode})", () =>
        {
            var services = new TlsService[2];
            using var fleet = new MoveFleet(2, conn => Tell(services[Reactor.Current!.ShardIndex], conn), null,
                (i, reactor) => services[i] = TlsService.Start(reactor, options()));
            (SslStream client, TcpConnection conn) = Connect(fleet);
            for (int i = 0; i < 20; i++)
            {
                Moves.To(conn, fleet.Reactors[i % 2]);
                Assert.Equal($"{i % 2}message {i:D2}", Exchange(client, $"message {i:D2}"));
            }
            Moves.To(conn, fleet.B);
            client.Write("bye"u8);
            Assert.Equal(0, client.Read(new byte[16]));   // a close_notify: an abrupt end throws
            client.Dispose();
            MoveFleet.AwaitLive(fleet.A, 0);
            MoveFleet.AwaitLive(fleet.B, 0);
        }, skip);

        runner.Test($"tls move: a session outlives the reactor its handshake was on, if its connection has moved away ({mode})", () =>
        {
            var services = new TlsService[2];
            using var fleet = new MoveFleet(2, conn => Tell(services[Reactor.Current!.ShardIndex], conn), null,
                (i, reactor) => services[i] = TlsService.Start(reactor, options()));
            (SslStream client, TcpConnection conn) = Connect(fleet);
            Assert.Equal("0hello", Exchange(client, "hello"));
            Moves.To(conn, fleet.B);
            fleet.A.Stop();
            Assert.True(fleet.Threads[0].Join(5_000), "the stop never ended");
            for (int i = 0; i < 10; i++)
            {
                Assert.Equal("1hello", Exchange(client, "hello"));
            }
            client.Dispose();
            MoveFleet.AwaitLive(fleet.B, 0);
        }, skip);
    }

    // The writer completed behind a flush the kernel holds: its close_notify is queued, and the FIN deferred, on the reactor
    // the connection is leaving. The send's end hands the connection over, and the reactor it comes to sends both. SslStream
    // reads a bare FIN as it does a close_notify, so the client here is one that tells them apart.
    private static void RegisterQueuedCloseNotify(Runner runner, string mode, Func<TlsOptions> options, bool skip)
    {
        runner.Test($"tls move: a close_notify queued behind a flush the kernel holds goes along with the move that flush's end makes, and the reactor it comes to sends it, then the FIN ({mode})", () =>
        {
            const int Answer = 1024 * 1024;
            var services = new TlsService[2];
            var queued = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var read = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var fleet = new MoveFleet(2, async conn =>
            {
                TlsSession session = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                await using var pipe = new TlsConnectionDualPipe(conn, session);
                ReadResult go = await pipe.Input.ReadAsync();
                pipe.Input.AdvanceTo(go.Buffer.End);
                TcpSockets.SetSendBuffer(conn.ClientFd, 64 * 1024);   // the answer's flush stays with the kernel until the client reads
                byte[] chunk = new byte[64 * 1024];
                for (int at = 0; at < Answer; at += chunk.Length)
                {
                    for (int i = 0; i < chunk.Length; i++)
                    {
                        chunk[i] = (byte)((at + i) % 251);
                    }
                    pipe.Output.Write(chunk);
                }
                Task<FlushResult> flush = pipe.Output.FlushAsync().AsTask();
                pipe.Output.Complete();
                Task<ReadResult> next = pipe.Input.ReadAsync().AsTask();   // parked, so the connection can move
                queued.TrySetResult(!flush.IsCompleted);
                await flush;
                ReadResult bye = await next;
                read.TrySetResult($"{Reactor.Current!.ShardIndex}{Encoding.ASCII.GetString(bye.Buffer.ToArray())}");
                pipe.Input.AdvanceTo(bye.Buffer.End);
            }, null, (i, reactor) => services[i] = TlsService.Start(reactor, options()));

            using RawTlsStream client = RawTlsStream.Connect(fleet.Port, receiveBuffer: 64 * 1024);
            client.Socket.ReceiveTimeout = 10_000;
            TcpConnection conn = fleet.TakeAccepted();
            client.Write("go"u8);
            Assert.True(queued.Task.Wait(5_000), "the handler never completed its writer");
            Assert.True(queued.Task.Result, "the flush was over at once, so nothing was queued behind it");
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn), 5_000), "the handler never got to wait in a read");
            Reactor other = fleet.Reactors[1 - conn.Reactor.ShardIndex];
            Assert.True(Moves.Begin(conn, other, patient: true), "the move was refused");
            Moves.WaitFor(conn, Moves.Waiting);
            Assert.True(Moves.FlushOutstandingOf(conn), "the flush is over, so the move didn't wait for it");

            var buffer = new byte[16 * 1024];
            long total = 0;
            for (int n; (n = client.Read(buffer)) > 0;)
            {
                for (int i = 0; i < n; i++)
                {
                    Assert.True(buffer[i] == (byte)((total + i) % 251), $"byte {total + i} is wrong");
                }
                total += n;
            }
            Assert.Equal((long)Answer, total);
            Assert.True(client.CloseNotify, $"the end without a close_notify (SSL error {client.LastError}): {Moves.Describe(conn)}");
            Assert.True(client.FinFollows(3_000), "no FIN right after the close_notify");
            Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, other), 5_000), $"the connection never moved: {Moves.Describe(conn)}");

            client.Write("bye"u8);
            Assert.True(read.Task.Wait(5_000), "what the client sent after the end never reached the handler");
            Assert.Equal($"{other.ShardIndex}bye", read.Task.Result);
        }, skip);
    }

    private static void RegisterOffReactor(Runner runner)
    {
        // SSL_write, SSL_read and SSL_free must not meet, and what is asked for from another thread lands on a reactor the
        // connection may have left by then.
        runner.Test("tls move: a pipe written from another thread, while its connection is moved all the time, keeps the session intact", () =>
        {
            const int Total = 4 << 20;
            TlsService[] services = new TlsService[3];
            using var fleet = new MoveFleet(3, async conn =>
            {
                TlsSession session = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                await using var pipe = new TlsConnectionDualPipe(conn, session);
                Task writing = Task.Run(async () =>
                {
                    for (int at = 0; at < Total; at += 1024)
                    {
                        Span<byte> span = pipe.Output.GetSpan(1024)[..1024];
                        for (int i = 0; i < span.Length; i++)
                        {
                            span[i] = (byte)((at + i) % 251);
                        }
                        pipe.Output.Advance(1024);
                        if ((await pipe.Output.FlushAsync()).IsCompleted)
                        {
                            return;
                        }
                        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                    }
                });
                while (true)
                {
                    ReadResult read = await pipe.Input.ReadAsync();
                    pipe.Input.AdvanceTo(read.Buffer.End);
                    if (read.IsCompleted)
                    {
                        break;
                    }
                }
                await writing;
            }, null, (i, reactor) => services[i] = TlsService.Start(reactor, Options()));

            using var shuffle = new Moves.Shuffle(fleet.Reactors);
            Task[] clients = Enumerable.Range(0, 3).Select(_ => Task.Run(() =>
            {
                using SslStream client = Authenticate(Moves.Connect(fleet.Port));
                using var over = new ManualResetEventSlim();
                Task sending = Task.Run(() =>   // keeps the reactor decrypting, and the read from waiting all the time
                {
                    var up = new byte[700];
                    while (!over.IsSet)
                    {
                        client.Write(up);
                        Thread.Sleep(1);
                    }
                });
                var buffer = new byte[16 * 1024];
                for (int got = 0; got < Total;)
                {
                    int n = client.Read(buffer);
                    Assert.True(n > 0, $"closed after {got} of {Total} bytes");
                    for (int i = 0; i < n; i++)
                    {
                        Assert.True(buffer[i] == (byte)((got + i) % 251), $"byte {got + i} is wrong");
                    }
                    got += n;
                }
                over.Set();
                sending.Wait();
            })).ToArray();
            Assert.True(Task.WaitAll(clients, 90_000), "a client never got it all");
            Assert.True(shuffle.Made > 10, $"only {shuffle.Made} moves were made");
        });

        runner.Test("tls move: what another thread asks of a pipe while its connection is between two reactors is done on the second", () =>
        {
            TlsConnectionDualPipe? pipe = null;
            var flushedOn = new TaskCompletionSource<Reactor?>(TaskCreationOptions.RunContinuationsAsynchronously);
            TlsService[] services = new TlsService[2];
            using var fleet = new MoveFleet(2, async conn =>
            {
                try
                {
                    TlsSession session = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                    pipe = new TlsConnectionDualPipe(conn, session);
                    while (!(await pipe.Input.ReadAsync()).IsCompleted)
                    {
                    }
                }
                catch (IOException)
                {
                    // one that came to the other reactor, and was dropped
                }
            }, null, (i, reactor) => services[i] = TlsService.Start(reactor, Options()));
            (SslStream client, TcpConnection conn) = Connect(fleet);
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn) && !conn.Pinned && pipe is not null, 5_000), "the handler never got to wait");

            Task flushing;
            using (Moves.Hold(fleet.B))
            {
                Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                flushing = Task.Run(async () =>
                {
                    pipe!.Output.Write("push"u8);
                    await pipe.Output.FlushAsync().ConfigureAwait(false);
                    flushedOn.SetResult(Reactor.Current);
                });
                Thread.Sleep(50);
                Assert.True(!flushing.IsCompleted, "the flush was made with the connection between two reactors");
            }
            var buffer = new byte[4];
            client.ReadExactly(buffer);
            Assert.Equal("push", Encoding.ASCII.GetString(buffer));
            Assert.True(flushing.Wait(5_000), "the flush never completed");
            Assert.True(ReferenceEquals(flushedOn.Task.Result, fleet.B), "it was made elsewhere");

            // And the end: the session is freed where it is read and written.
            Task disposing;
            using (Moves.Hold(fleet.A))
            {
                Assert.True(Moves.Begin(conn, fleet.A), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                pipe!.Output.Write("last"u8);   // not flushed: its end is to carry it out
                disposing = Task.Run(async () => await pipe.DisposeAsync());
                Thread.Sleep(50);
                Assert.True(!disposing.IsCompleted, "the session was freed with the connection between two reactors");
            }
            Assert.True(disposing.Wait(5_000), "the pipe was never disposed");
            client.ReadExactly(buffer);
            Assert.Equal("last", Encoding.ASCII.GetString(buffer));
            Assert.Equal(0, client.Read(new byte[16]));
            client.Dispose();
            MoveFleet.AwaitLive(fleet.A, 0);
            MoveFleet.AwaitLive(fleet.B, 0);
        });

        runner.Test("tls move: a flush another thread asks for while its connection is on its way from a reactor that stopped is made on the one it goes to", () =>
        {
            TlsConnectionDualPipe? pipe = null;
            var flushed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            using MoveFleet fleet = PipeFleet(made => pipe = made);
            (SslStream client, TcpConnection conn) = Connect(fleet);
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn) && !conn.Pinned && pipe is not null, 5_000), "the handler never got to wait");

            Task flushing;
            using (Moves.Hold(fleet.B))
            {
                Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                fleet.A.Stop();
                Assert.True(fleet.Threads[0].Join(10_000), "the stop never ended");   // past its wait for what it gave away
                flushing = Task.Run(async () =>
                {
                    pipe!.Output.Write("push"u8);
                    FlushResult result = await pipe.Output.FlushAsync().ConfigureAwait(false);
                    flushed.SetResult($"{Reactor.Current?.ShardIndex} {result.IsCompleted}");
                });
                Thread.Sleep(50);
                Assert.True(!flushing.IsCompleted, "the flush was over with the connection between two reactors");
            }
            var buffer = new byte[4];
            client.ReadExactly(buffer);
            Assert.Equal("push", Encoding.ASCII.GetString(buffer));
            Assert.True(flushing.Wait(5_000), "the flush never completed");
            Assert.Equal("1 False", flushed.Task.Result);   // made on the second, which goes on
        });

        runner.Test("tls move: a faulted Complete from another thread, which the pipe's dispose overtakes on the connection's new reactor, still drops what was staged", () =>
        {
            TlsConnectionDualPipe? pipe = null;
            using MoveFleet fleet = PipeFleet(made => pipe = made);
            (SslStream client, TcpConnection conn) = Connect(fleet);
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn) && !conn.Pinned && pipe is not null, 5_000), "the handler never got to wait");

            Moves.Held a;
            using (Moves.Hold(fleet.B))
            {
                Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                a = Moves.Hold(fleet.A);   // the Complete goes where this thread sees the connection, A, and waits there
                pipe!.Output.Write("half"u8);
                pipe.Output.Complete(new InvalidOperationException("the response failed"));
            }

            using (a)
            {
                Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));
                Assert.True(Task.Run(async () => await pipe.DisposeAsync()).Wait(5_000), "the pipe was never disposed");   // on B, ahead of it
            }
            // The end, and no half a response before it: a faulted completion ends with the FIN alone, which SslStream reads
            // as 0, as it does a close_notify.
            Assert.Equal(0, client.Read(new byte[16]));
            client.Dispose();
            MoveFleet.AwaitLive(fleet.A, 0);
            MoveFleet.AwaitLive(fleet.B, 0);
        });
    }

    // The faulted case's sequence, completed cleanly, under kTLS send, whose writer is the connection's own: the Complete
    // from the test thread goes to A, held there, and the dispose overtakes it on B. Its end runs there, so the handler,
    // let go of on B once the dispose ends its read, finds the close_notify queued.
    private static void RegisterOvertakenComplete(Runner runner, bool ktls)
    {
        runner.Test("tls move (kTLS send): a clean Complete from another thread, overtaken by the pipe's dispose on the connection's new reactor: what was written, then a close_notify, then the FIN", () =>
        {
            TlsConnectionDualPipe? pipe = null;
            using MoveFleet fleet = PipeFleet(made => pipe = made, () => Options(kernelTx: true));
            (RawTlsStream client, TcpConnection conn) = ConnectRaw(fleet);
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn) && !conn.Pinned && pipe is not null, 5_000), "the handler never got to wait");

            Moves.Held a = CompleteInTransit(fleet, conn, pipe!);
            using (a)
            {
                Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));
                Assert.True(Task.Run(async () => await pipe!.DisposeAsync()).Wait(5_000), "the pipe was never disposed");   // on B, ahead of it
            }
            AssertWholeThenEnd(client);
            client.Dispose();
        }, !ktls);

        (string Name, Func<TlsOptions> Options, bool Skip)[] modes =
        [
            ("BoringSSL", () => Options(), false),
            ("kTLS send", () => Options(kernelTx: true), !ktls),
            ("kTLS both ways", () => Options(kernelTx: true, kernelRx: true), !ktls),
        ];
        foreach ((string mode, Func<TlsOptions> options, bool skip) in modes)
        {
            // The handler disposes its pipe on B, then returns there: its release, which makes the FIN, comes before the end
            // held on A. The dispose's Complete runs that end first, so the close_notify is queued ahead of the FIN.
            runner.Test($"tls move ({mode}): a clean Complete from another thread in transit, then the pipe disposed by its handler, which returns, on the connection's new reactor, ahead of the end held where it was: what was written, then a close_notify, then the FIN", () =>
            {
                var end = new TaskCompletionSource();   // inline: the handler goes on on the thread that completes it
                TlsConnectionDualPipe? pipe = null;
                using MoveFleet fleet = PipeFleet(made => pipe = made, options, end.Task);
                (RawTlsStream client, TcpConnection conn) = ConnectRaw(fleet);
                Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn) && !conn.Pinned && pipe is not null, 5_000), "the handler never got to wait");

                Moves.Held a = CompleteInTransit(fleet, conn, pipe!);
                using (a)
                {
                    Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));
                    end.SetResult();   // the dispose and the release go to B, where the connection is now
                    Assert.True(SpinWait.SpinUntil(() => conn.IsClosed && Moves.WriteSideEndedOf(conn), 5_000), "the handler was never let go");
                }
                AssertWholeThenEnd(client);
                client.Dispose();
                MoveFleet.AwaitLive(fleet.A, 0);
                MoveFleet.AwaitLive(fleet.B, 0);
            }, skip);

            if (mode == "BoringSSL")
            {
                continue;   // its writer encrypts on the reactor: what it holds can't go ahead of a cancel that overtakes its end
            }

            // The writer's Complete flushed what it held from the test thread, and the flush follows the connection to B, so
            // the pipe's cancel there, ahead of the end held on A, puts its close_notify after those bytes.
            runner.Test($"tls move ({mode}): a clean Complete from another thread in transit, then the pipe's cancel on the connection's new reactor, ahead of the end held where it was: what was written, then a close_notify, then the FIN", () =>
            {
                TlsConnectionDualPipe? pipe = null;
                using MoveFleet fleet = PipeFleet(made => pipe = made, options);
                (RawTlsStream client, TcpConnection conn) = ConnectRaw(fleet);
                Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn) && !conn.Pinned && pipe is not null, 5_000), "the handler never got to wait");

                Moves.Held a = CompleteInTransit(fleet, conn, pipe!);
                using (a)
                {
                    Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));
                    pipe!.Output.CancelPendingFlush();   // posted to B, where the connection is now
                    Assert.True(SpinWait.SpinUntil(() => conn.IsClosed && Moves.WriteSideEndedOf(conn), 5_000), "the cancel never ended the connection");
                }
                AssertWholeThenEnd(client);
                Assert.True(Task.Run(async () => await pipe!.DisposeAsync()).Wait(5_000), "the pipe was never disposed");
                client.Dispose();
                MoveFleet.AwaitLive(fleet.A, 0);
                MoveFleet.AwaitLive(fleet.B, 0);
            }, skip);
        }
    }

    // The connection given to B, held, while the test thread writes "half" and completes the writer: its end goes where this
    // thread sees the connection, A, held from then on. B is let go; the caller lets A go.
    private static Moves.Held CompleteInTransit(MoveFleet fleet, TcpConnection conn, TlsConnectionDualPipe pipe)
    {
        Moves.Held a;
        using (Moves.Hold(fleet.B))
        {
            Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
            Moves.WaitFor(conn, Moves.Given);
            a = Moves.Hold(fleet.A);
            pipe.Output.Write("half"u8);
            pipe.Output.Complete();
        }
        return a;
    }

    // The 4 bytes written, then a close_notify, then the FIN.
    private static void AssertWholeThenEnd(RawTlsStream client)
    {
        client.Socket.ReceiveTimeout = 10_000;
        var got = new MemoryStream();
        var buffer = new byte[64];
        for (int n; (n = client.Read(buffer)) > 0;)
        {
            got.Write(buffer, 0, n);
        }
        string answer = Encoding.ASCII.GetString(got.ToArray());
        Assert.True(answer == "half", $"{answer.Length} of the 4 bytes written arrived before the end");
        Assert.True(client.CloseNotify, $"the 4 bytes, then the end without a close_notify (SSL error {client.LastError})");
        Assert.True(client.FinFollows(3_000), "no FIN right after the close_notify");
    }

    // Two reactors, each with its TLS service, whose handlers wrap the connection in a pipe and wait in a read: the pipe
    // of one that completed its handshake (those the kernel put elsewhere are dropped before theirs). Given an end, a
    // handler waits for it instead, its read left parked, then disposes its pipe and returns.
    private static MoveFleet PipeFleet(Action<TlsConnectionDualPipe> made, Func<TlsOptions>? options = null, Task? end = null)
    {
        options ??= () => Options();
        TlsService[] services = new TlsService[2];
        return new MoveFleet(2, async conn =>
        {
            try
            {
                TlsSession session = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                var pipe = new TlsConnectionDualPipe(conn, session);
                made(pipe);
                if (end is not null)
                {
                    await Task.WhenAny(pipe.Input.ReadAsync().AsTask(), end);
                    await pipe.DisposeAsync();
                    return;
                }
                while (!(await pipe.Input.ReadAsync()).IsCompleted)
                {
                }
            }
            catch (IOException)
            {
                // one that came to the other reactor, and was dropped
            }
        }, null, (i, reactor) => services[i] = TlsService.Start(reactor, options()));
    }

    private static void RegisterHandshake(Runner runner)
    {
        runner.Test("tls move: a connection stays until its handshake is over, and a pin of its handler's stays after it", () =>
        {
            foreach (bool pinned in new[] { false, true })
            {
                TlsService[] services = new TlsService[2];
                using var fleet = new MoveFleet(2, conn =>
                {
                    conn.Pinned = pinned;
                    return Tell(services[Reactor.Current!.ShardIndex], conn);
                }, null, (i, reactor) => services[i] = TlsService.Start(reactor, Options()));

                (Socket socket, TcpConnection conn) = fleet.Connect();
                Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handshake never got to wait");
                Assert.True(conn.Pinned && !Moves.Begin(conn, fleet.B), "a connection waiting for its handshake began to move");
                using SslStream client = Authenticate(socket);
                Assert.Equal("0hello", Exchange(client, "hello"));
                Assert.Equal(pinned, conn.Pinned);
                if (!pinned)
                {
                    Moves.To(conn, fleet.B);
                    Assert.Equal("1hello", Exchange(client, "hello"));
                }
                else
                {
                    Assert.True(!Moves.Begin(conn, fleet.B), "a pinned connection began to move");
                }
            }
        });

        runner.Test("tls move: a failed handshake leaves no pin behind", () =>
        {
            TlsService[] services = new TlsService[2];
            var failed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var fleet = new MoveFleet(2, async conn =>
            {
                try
                {
                    await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                }
                catch (IOException)
                {
                    failed.TrySetResult(conn.Pinned);
                }
            }, null, (i, reactor) => services[i] = TlsService.Start(reactor, Options()));
            (Socket client, TcpConnection _) = fleet.Connect();
            client.Send("this is no ClientHello"u8);
            Assert.True(failed.Task.Wait(5_000), "the handshake never failed");
            Assert.True(!failed.Task.Result, "the connection is still pinned");
        });

        runner.Test("tls move: encrypting on a reactor the connection has left is refused", () =>
        {
            TlsSession? session = null;
            TlsService[] services = new TlsService[2];
            using var fleet = new MoveFleet(2, async conn =>
            {
                TlsSession? mine = null;
                try
                {
                    mine = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                    session = mine;
                    while (!(await conn.ReadAsync()).IsClosed)
                    {
                    }
                }
                catch (IOException)
                {
                    // one that came to the other reactor, and was dropped
                }
                finally
                {
                    mine?.Dispose();
                }
            }, null, (i, reactor) => services[i] = TlsService.Start(reactor, Options()));
            (SslStream _, TcpConnection conn) = Connect(fleet);
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && !conn.Pinned && session is not null, 5_000), "the handler never got to wait");
            using (Moves.Hold(fleet.B))
            {
                Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                Moves.On(fleet.A, () => Assert.Throws<InvalidOperationException>(() => session!.Write(conn, "x"u8), "reactor"));
            }
            Moves.WaitFor(conn, Moves.None);
            Moves.On(fleet.A, () => Assert.Throws<InvalidOperationException>(() => session!.Write(conn, "x"u8), "reactor"));
        });
    }

    private static TlsOptions Options(bool kernelTx = false, bool kernelRx = false)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        return new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx, KernelRx = kernelRx };
    }

    private static (SslStream Client, TcpConnection Conn) Connect(MoveFleet fleet)
    {
        (Socket socket, TcpConnection conn) = fleet.Connect();
        return (Authenticate(socket), conn);
    }

    // A client that tells a close_notify from a bare FIN, of a connection the fleet's first reactor accepted.
    private static (RawTlsStream Client, TcpConnection Conn) ConnectRaw(MoveFleet fleet)
    {
        (Socket socket, TcpConnection conn) = fleet.Connect();
        return (RawTlsStream.Over(socket), conn);
    }

    private static SslStream Authenticate(Socket socket)
    {
        var client = new SslStream(new NetworkStream(socket, ownsSocket: true), leaveInnerStreamOpen: false, (_, _, _, _) => true) { ReadTimeout = 30_000 };
        client.AuthenticateAsClient(new SslClientAuthenticationOptions { TargetHost = "localhost" });
        return client;
    }

    private static string Exchange(SslStream client, string message)
    {
        client.Write(Encoding.ASCII.GetBytes(message));
        var answer = new byte[message.Length + 1];
        client.ReadExactly(answer);
        return Encoding.ASCII.GetString(answer);
    }

    private static void Echo(int port, int id, int total)
    {
        using SslStream client = Authenticate(Moves.Connect(port, 30_000));
        Task sending = Task.Run(() =>
        {
            var random = new Random(id);
            var message = new byte[6_000];
            for (int sent = 0; sent < total;)
            {
                int length = Math.Min(random.Next(1, message.Length), total - sent);
                for (int i = 0; i < length; i++)
                {
                    message[i] = (byte)((sent + i + id) % 251);
                }
                client.Write(message.AsSpan(0, length));
                sent += length;
                if (random.Next(8) == 0)
                {
                    Thread.Sleep(1);
                }
            }
        });
        var buffer = new byte[16 * 1024];
        for (int got = 0; got < total;)
        {
            int n = client.Read(buffer);
            Assert.True(n > 0, $"client {id}: closed after {got} of {total} bytes");
            for (int i = 0; i < n; i++)
            {
                Assert.True(buffer[i] == (byte)((got + i + id) % 251), $"client {id}: byte {got + i} is wrong");
            }
            got += n;
        }
        sending.Wait();
        client.ShutdownAsync().Wait(5_000);
    }

    private static async Task Pipes(TlsService service, TcpConnection conn)
    {
        TlsSession session = await service.AcceptAsync(conn);
        await using var pipe = new TlsConnectionDualPipe(conn, session);
        while (true)
        {
            ReadResult read = await pipe.Input.ReadAsync();
            foreach (ReadOnlyMemory<byte> segment in read.Buffer)
            {
                pipe.Output.Write(segment.Span);
            }
            pipe.Input.AdvanceTo(read.Buffer.End);
            await pipe.Output.FlushAsync();
            if (read.IsCompleted)
            {
                return;
            }
        }
    }

    private static async Task Raw(TlsService service, TcpConnection conn)
    {
        TlsSession? session = null;
        try
        {
            session = await service.AcceptAsync(conn);
            if (session.DrainPlaintext() is { IsEmpty: false } first)
            {
                session.Write(conn, first);
                await conn.FlushAsync();
            }
            while (true)
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                bool any = false;
                while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
                {
                    if (item.HasBuffer)
                    {
                        any |= EchoItem(session, conn, item);
                        conn.ReturnBuffer(in item);
                    }
                }
                if (any)
                {
                    await conn.FlushAsync();
                }
                if (snapshot.IsClosed || session.Closed)
                {
                    return;
                }
            }
        }
        finally
        {
            session?.Dispose();
        }
    }

    private static unsafe bool EchoItem(TlsSession session, TcpConnection conn, in SpscRecvRing.Item item)
    {
        ReadOnlySpan<byte> plain = session.Decrypt(item.Ptr, item.Len);
        session.Write(conn, plain);
        return !plain.IsEmpty;
    }

    // MoveFleet.Tell over TLS, until it reads "bye".
    private static async Task Tell(TlsService service, TcpConnection conn)
    {
        TlsSession session;
        try
        {
            session = await service.AcceptAsync(conn);
        }
        catch (IOException)
        {
            return;   // one that came to the other reactor, and was dropped
        }
        await using var pipe = new TlsConnectionDualPipe(conn, session);
        Assert.True(ReferenceEquals(pipe.Connection, conn), "a pipe's Connection is not the one it was made over");
        while (true)
        {
            ReadResult read = await pipe.Input.ReadAsync();
            string got = Encoding.ASCII.GetString(read.Buffer.ToArray());
            pipe.Input.AdvanceTo(read.Buffer.End);
            if (got == "bye" || read.IsCompleted)
            {
                return;
            }
            if (got.Length > 0)
            {
                pipe.Output.Write(Encoding.ASCII.GetBytes($"{Reactor.Current!.ShardIndex}{got}"));
                await pipe.Output.FlushAsync();
            }
        }
    }
}
