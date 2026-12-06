using System.Buffers;
using System.IO.Pipelines;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// What <see cref="TlsMoveTests"/> covers under BoringSSL only, under kTLS: a writer used from other threads while its connection moves, a flush asked for in transit, and reads and writes made only from the thread pool.
/// There the pipe's writer is the connection's own (<see cref="TcpConnectionPipeWriter"/>), so a flush from another thread
/// is armed where it is asked for, and one asked for while the connection is between two reactors is sent by the one it
/// comes to (Reactor.Adopt), as TlsConnectionDualPipe's remarks say. The kernel keeps the TLS state, so the records have to
/// come out whole and in order whichever ring sends them. And what only kTLS has: a close_notify sent on the ring, outside
/// any flush, which a move waits for.
/// </summary>
internal static class TlsMoveKtlsTests
{
    public static void Register(Runner runner, bool ktls)
    {
        (string Name, Func<TlsOptions> Options, bool Skip)[] modes =
        [
            ("BoringSSL", () => Options(), false),
            ("kTLS send", () => Options(kernelTx: true), !ktls),
            ("kTLS both ways", () => Options(kernelTx: true, kernelRx: true), !ktls),
        ];

        foreach ((string mode, Func<TlsOptions> options, bool skip) in modes)
        {
            RegisterWrittenElsewhere(runner, mode, options, skip);
            RegisterServedElsewhere(runner, mode, options, skip);
            if (mode != "BoringSSL")   // TlsMoveTests has these under BoringSSL
            {
                RegisterInTransit(runner, mode, options, skip);
                RegisterFromAStoppedReactor(runner, mode, options, skip);
                RegisterCloseNotifyOut(runner, mode, options, skip);
            }
        }
    }

    // TlsMoveTests' "a pipe written from another thread, while its connection is moved all the time, keeps the session
    // intact", in every mode: under kTLS every flush is armed on the writing thread, while the connection is moved, given
    // with its send in flight (FinishSend's hand-over) or picked up by the reactor it comes to.
    private static void RegisterWrittenElsewhere(Runner runner, string mode, Func<TlsOptions> options, bool skip)
    {
        runner.Test($"tls move ({mode}): a pipe written from another thread while its connection is moved all the time delivers every byte, in order", () =>
        {
            const int Total = 4 << 20;
            var services = new TlsService[3];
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
            }, null, (i, reactor) => services[i] = TlsService.Start(reactor, options()));

            using var shuffle = new Moves.Shuffle(fleet.Reactors);
            Task[] clients = Enumerable.Range(0, 3).Select(_ => Task.Run(() =>
            {
                using SslStream client = Authenticate(Moves.Connect(fleet.Port));
                using var over = new ManualResetEventSlim();
                Task sending = Task.Run(() =>   // keeps a read waiting, and the reactor reading, all the time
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
                    int n = client.Read(buffer);   // a record cut, doubled or out of order fails its MAC here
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
        }, skip);
    }

    // Every read and every flush from the thread pool, while the connection is moved all the time: under BoringSSL each read
    // that has to decrypt crosses to wherever the connection is (TlsDecryptingPipeReader.FillOnReactor) and so does each flush;
    // under kTLS RX the read parks from the pool on the connection's own reader. The client checks every byte it gets back.
    private static void RegisterServedElsewhere(Runner runner, string mode, Func<TlsOptions> options, bool skip)
    {
        foreach (bool moving in new[] { false, true })
        runner.Test($"tls move ({mode}): a pipe read and written only from the thread pool{(moving ? ", while its connection is moved all the time," : "")} echoes every byte", () =>
        {
            var ends = new System.Collections.Concurrent.ConcurrentQueue<string>();
            var services = new TlsService[3];
            using var fleet = new MoveFleet(3, async conn =>
            {
                TlsSession session;
                try
                {
                    session = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                }
                catch (IOException)
                {
                    return;
                }
                await using var pipe = new TlsConnectionDualPipe(conn, session);
                await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                long echoed = 0;
                try
                {
                    while (true)
                    {
                        ReadResult read = await pipe.Input.ReadAsync().ConfigureAwait(false);
                        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);   // off the reactor it completed on
                        foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                        {
                            pipe.Output.Write(segment.Span);
                        }
                        echoed += read.Buffer.Length;
                        pipe.Input.AdvanceTo(read.Buffer.End);
                        FlushResult flushed = await pipe.Output.FlushAsync().ConfigureAwait(false);
                        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                        if (read.IsCompleted || flushed.IsCompleted)
                        {
                            if (echoed < 200_000)
                            {
                                ends.Enqueue($"after {echoed} bytes: read completed {read.IsCompleted}, flush completed {flushed.IsCompleted}, closed {conn.IsClosed}, overflowed {conn.RecvOverflowed}, session closed {session.Closed}");
                            }
                            break;
                        }
                    }
                }
                catch (Exception e)
                {
                    ends.Enqueue($"after {echoed} bytes: {e.GetType().Name}: {e.Message} at {e.StackTrace?.Split('\n').FirstOrDefault()?.Trim()}");
                    throw;
                }
                await new ReactorSwitch(conn.RingHost);   // the pipe is disposed where the connection is, as from anywhere
            }, null, (i, reactor) => services[i] = TlsService.Start(reactor, options()));
            using var shuffle = moving ? new Moves.Shuffle(fleet.Reactors) : null;

            Task[] clients = Enumerable.Range(0, 4).Select(id => Task.Run(() =>
            {
                for (int n = 0; n < 3; n++)
                {
                    EchoInTurn(fleet.Port, (id * 10) + n, 200_000);
                }
            })).ToArray();
            try
            {
                Assert.True(Task.WaitAll(clients, 90_000), "a client never got all it sent back");
            }
            catch (Exception e)
            {
                Thread.Sleep(500);
                throw new Exception($"{e.Message}; the server's ends: {string.Join(" | ", ends)}");
            }
            Assert.True(shuffle is null || shuffle.Made > 20, $"only {shuffle?.Made} moves were made");
        }, skip);
    }

    // One message at a time, each read back before the next is sent: a handler that crosses to the thread pool for every
    // read and flush is slower than a client can send, and one that falls more than TcpOptions.RecvQueueEntries receives
    // behind has its connection closed, moves or none.
    private static void EchoInTurn(int port, int id, int total)
    {
        using SslStream client = Authenticate(Moves.Connect(port, 30_000));
        var random = new Random(id);
        var message = new byte[6_000];
        var back = new byte[6_000];
        for (int sent = 0; sent < total;)
        {
            int length = Math.Min(random.Next(1, message.Length), total - sent);
            for (int i = 0; i < length; i++)
            {
                message[i] = (byte)((sent + i + id) % 251);
            }
            client.Write(message.AsSpan(0, length));
            for (int got = 0; got < length;)
            {
                int n = client.Read(back.AsSpan(got, length - got));
                Assert.True(n > 0, $"client {id}: closed after {sent + got} of {total} bytes");
                got += n;
            }
            Assert.True(back.AsSpan(0, length).SequenceEqual(message.AsSpan(0, length)), $"client {id}: bytes {sent} to {sent + length} are wrong");
            sent += length;
        }
        client.ShutdownAsync().Wait(5_000);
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

    // TlsMoveTests' "what another thread asks of a pipe while its connection is between two reactors is done on the second",
    // under kTLS: the flush is armed in transit and picked up by the arrival; the dispose's staged bytes, its flush and its
    // close_notify (Ktls.SendCloseNotify) are made on the reactor the connection came to.
    private static void RegisterInTransit(Runner runner, string mode, Func<TlsOptions> options, bool skip)
    {
        runner.Test($"tls move ({mode}): a flush another thread asks for while its connection is between two reactors is sent by the second, and so is the dispose", () =>
        {
            TlsConnectionDualPipe? pipe = null;
            var flushedOn = new TaskCompletionSource<Reactor?>(TaskCreationOptions.RunContinuationsAsynchronously);
            using MoveFleet fleet = PipeFleet(options, made => pipe = made);
            (SslStream client, TcpConnection conn) = Connect(fleet);
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn) && !conn.Pinned && pipe is not null, 5_000), "the handler never got to wait");
            Assert.True(pipe!.Output is TcpConnectionPipeWriter, $"the writer is {pipe.Output.GetType().Name}");

            Task flushing;
            using (Moves.Hold(fleet.B))
            {
                Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                flushing = Task.Run(async () =>
                {
                    pipe.Output.Write("push"u8);
                    await pipe.Output.FlushAsync().ConfigureAwait(false);
                    flushedOn.SetResult(Reactor.Current);
                });
                Thread.Sleep(50);
                Assert.True(!flushing.IsCompleted, "the flush was made with the connection between two reactors");
                Assert.True(Moves.FlushOutstandingOf(conn), "the flush is not waiting for the reactor the connection goes to");
            }
            var buffer = new byte[4];
            client.ReadExactly(buffer);
            Assert.Equal("push", Encoding.ASCII.GetString(buffer));
            Assert.True(flushing.Wait(5_000), "the flush never completed");
            Assert.True(ReferenceEquals(flushedOn.Task.Result, fleet.B), $"it was made on {flushedOn.Task.Result?.ShardIndex}");

            // Once more, with the flush armed by the thread of the reactor the connection is leaving.
            Assert.Equal("1echo", Exchange(client, "echo"));
            Task disposing;
            using (Moves.Hold(fleet.A))
            {
                Assert.True(Moves.Begin(conn, fleet.A), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                Moves.On(fleet.B, () => pipe.Output.Write("from B"u8));   // into the slab, on B's thread, which isn't its own
                pipe.Output.Write(", last"u8);   // not flushed: the dispose is to carry it out
                disposing = Task.Run(async () => await pipe.DisposeAsync());
                Thread.Sleep(50);
                Assert.True(!disposing.IsCompleted, "the pipe was disposed with the connection between two reactors");
            }
            Assert.True(disposing.Wait(5_000), "the pipe was never disposed");
            var last = new byte[12];
            client.ReadExactly(last);
            Assert.Equal("from B, last", Encoding.ASCII.GetString(last));
            Assert.Equal(0, client.Read(new byte[16]));   // the end: a FIN under kTLS send, where the pipe's dispose from another thread doesn't send a close_notify yet (also on main), a close_notify both ways
            client.Dispose();
            MoveFleet.AwaitLive(fleet.A, 0);
            MoveFleet.AwaitLive(fleet.B, 0);
        }, skip);
    }

    // The PostsClosed path for the connection's own writer: the reactor the connection is leaving has stopped, so the arm
    // reads where to go (the stopped one, or the one it comes to) after the arrival may already have looked.
    private static void RegisterFromAStoppedReactor(Runner runner, string mode, Func<TlsOptions> options, bool skip)
    {
        runner.Test($"tls move ({mode}): a flush another thread asks for while its connection is on its way from a reactor that stopped is made on the one it goes to", () =>
        {
            TlsConnectionDualPipe? pipe = null;
            var flushed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            using MoveFleet fleet = PipeFleet(options, made => pipe = made);
            (SslStream client, TcpConnection conn) = Connect(fleet);
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn) && !conn.Pinned && pipe is not null, 5_000), "the handler never got to wait");

            Task flushing;
            using (Moves.Hold(fleet.B))
            {
                Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                fleet.A.Stop();
                Assert.True(fleet.Threads[0].Join(10_000), "the stop never ended");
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
            Assert.Equal("1 False", flushed.Task.Result);
            Assert.Equal("1again", Exchange(client, "again"));
        }, skip);
    }

    private static void RegisterCloseNotifyOut(Runner runner, string mode, Func<TlsOptions> options, bool skip)
    {
        // The writer's completion sends the close_notify, the kernel's alert, into a socket with no room for it, so the
        // alert's send stays out on the ring until the client reads, and its completion makes the FIN there. A move begun
        // meanwhile, of a connection whose handler waits in a read, waits for it. (BoringSSL's close_notify is a flush of
        // the connection's, which a move waits for anyway, and a send that small goes into the socket's last segment
        // whatever its send buffer.)
        runner.Test($"tls move ({mode}): a connection whose close_notify waits on the ring for room in the socket moves once it is out, and its handler reads on there", () =>
        {
            const int Unsent = 512 * 1024;
            var services = new TlsService[2];
            var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var read = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var fleet = new MoveFleet(2, async conn =>
            {
                TlsSession session = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                await using var pipe = new TlsConnectionDualPipe(conn, session);
                ReadResult go = await pipe.Input.ReadAsync();
                pipe.Input.AdvanceTo(go.Buffer.End);
                if (TcpSockets.SendBuffer(conn.ClientFd) < 2 * Unsent)
                {
                    completed.TrySetResult(false);
                    return;
                }

                // Into the socket at once, which keeps most of it unsent, as the client reads nothing yet; then the
                // socket's send buffer is cut below what it holds, so nothing more has room.
                byte[] chunk = new byte[64 * 1024];
                for (int sent = 0; sent < Unsent; sent += chunk.Length)
                {
                    pipe.Output.Write(chunk);
                }
                await pipe.Output.FlushAsync();
                TcpSockets.SetSendBuffer(conn.ClientFd, 4096);
                pipe.Output.Complete();
                completed.TrySetResult(true);

                ReadResult bye = await pipe.Input.ReadAsync();
                read.TrySetResult($"{Reactor.Current!.ShardIndex}{Encoding.ASCII.GetString(bye.Buffer.ToArray())}");
                pipe.Input.AdvanceTo(bye.Buffer.End);
            }, null, (i, reactor) => services[i] = TlsService.Start(reactor, options()));

            using RawTlsStream client = RawTlsStream.Connect(fleet.Port, receiveBuffer: 64 * 1024);
            TcpConnection conn = fleet.TakeAccepted();
            client.Write("go"u8);
            Assert.True(completed.Task.Wait(5_000), "the handler never completed its writer");
            if (!completed.Task.Result)
            {
                throw new SkipException($"a loopback socket's send buffer holds less than {2 * Unsent} bytes here");
            }
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.HoldsNothingOf(conn), 5_000), "the handler never got to wait in a read");

            Reactor home = conn.Reactor;
            Reactor other = fleet.Reactors[1 - home.ShardIndex];
            Assert.True(Moves.Begin(conn, other, patient: true), "the move was refused");
            Thread.Sleep(200);
            Assert.True(ReferenceEquals(conn.Reactor, home) && Moves.StateOf(conn) == Moves.Waiting,
                $"the connection moved with its close_notify still out: {Moves.Describe(conn)}");

            // The client reads: the answer, the close_notify, the FIN. Then the move goes on.
            byte[] buffer = new byte[16 * 1024];
            long total = 0;
            for (int n; (n = client.Read(buffer)) > 0;)
            {
                total += n;
            }
            Assert.Equal(Unsent, total);
            Assert.True(client.CloseNotify, $"the end without a close_notify (SSL error {client.LastError})");
            Assert.True(client.FinFollows(3_000), "no FIN right after the close_notify");
            Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, other), 5_000), $"the connection never moved: {Moves.Describe(conn)}");

            client.Write("bye"u8);
            Assert.True(read.Task.Wait(5_000), "what the client sent after the end never reached the handler");
            Assert.Equal($"{other.ShardIndex}bye", read.Task.Result);
        }, skip);
    }

    // Two reactors, each with its TLS service, whose handlers wrap the connection in a pipe and answer each read with the
    // digit of the reactor they read it on: the pipe of one that completed its handshake.
    private static MoveFleet PipeFleet(Func<TlsOptions> options, Action<TlsConnectionDualPipe> made)
    {
        var services = new TlsService[2];
        return new MoveFleet(2, async conn =>
        {
            try
            {
                TlsSession session = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                var pipe = new TlsConnectionDualPipe(conn, session);
                made(pipe);
                while (true)
                {
                    ReadResult read = await pipe.Input.ReadAsync();
                    string got = Encoding.ASCII.GetString(read.Buffer.ToArray());
                    pipe.Input.AdvanceTo(read.Buffer.End);
                    if (read.IsCompleted)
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
            catch (IOException)
            {
                // one that came to the other reactor, and was dropped
            }
            catch (InvalidOperationException)
            {
                // a read after the test disposed the pipe
            }
        }, null, (i, reactor) => services[i] = TlsService.Start(reactor, options()));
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
}
