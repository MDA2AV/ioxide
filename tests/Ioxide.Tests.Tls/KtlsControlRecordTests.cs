using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.InteropServices;
using System.Text;
using ioxide;
using ioxide.tls;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// The client's records that aren't application data, under each backend. Under kTLS receive the kernel hands one over
/// only with its type, so the reactor's plain recv stops at it with EIO, and the reactor reads it there.
/// </summary>
internal static class KtlsControlRecordTests
{
    public static void Register(Runner runner, bool ktls)
    {
        foreach ((string mode, bool tx, bool rx) in new[] { ("BoringSSL", false, false), ("kTLS send", true, false), ("kTLS both ways", true, true) })
        {
            bool kernelTx = tx, kernelRx = rx;

            // Under kTLS receive the recv stopped at the close_notify is armed again past its batch: only that sees the FIN.
            runner.Test($"tls ({mode}): a client that sends its request, then its close_notify, and reads on gets its answer, then the server's close_notify, and its FIN ends the connection", () =>
            {
                (string server, string answer, bool closeNotify, Reactor reactor) = HalfClose(kernelTx, kernelRx, Shared);
                Assert.Equal($"7 bytes, then the end, the client's close_notify True, kTLS send {kernelTx}, receive {kernelRx}", server);
                Assert.Equal("answer to request", answer);
                Assert.True(closeNotify, "the answer ended without the server's close_notify");
                Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 10_000), "the client closed and its connection is still held");
            }, skip: tx && !ktls);

            // The close_notify reaches the reactor in the batch that brought the request, after a handler that answers without
            // awaiting its flush has let go: the server's own close_notify, queued behind that flush, still goes out.
            runner.Test($"tls ({mode}): a client whose request and close_notify come together gets the answer a handler left to the pipe's end, then the server's close_notify", () =>
            {
                (string answer, bool closeNotify) = HalfCloseWithRequest(kernelTx, kernelRx);
                Assert.Equal("answer to request", answer);
                Assert.True(closeNotify, "the answer ended without the server's close_notify");
            }, skip: tx && !ktls);

            // A handler on the raw API, as the docs' TLS handler is, ends its loop on the snapshot's end or the session's.
            // Under kTLS receive the snapshot says the input ended while the connection stays open: its answer and its
            // close_notify still go out.
            runner.Test($"tls ({mode}): a handler on the raw API sees a client's close_notify as the end of its input, its connection still open, and the client gets its answer, then the server's close_notify", () =>
            {
                (string server, string answer, bool closeNotify) = RawHalfClose(kernelTx, kernelRx);
                Assert.Equal($"request, the end in the snapshot {kernelRx}, the client's close_notify True, the connection closed False", server);
                Assert.Equal("answer to request", answer);
                Assert.True(closeNotify, "the answer ended without the server's close_notify");
            }, skip: tx && !ktls);

            // A client's fatal alert isn't its close_notify, though both are alerts: the connection ends unanswered.
            runner.Test($"tls ({mode}): a client's fatal alert after its request ends the connection unanswered, not as its close_notify", () =>
            {
                (string server, string answer) = FatalAlert(kernelTx, kernelRx);
                Assert.Equal("the client's close_notify False", server);
                Assert.Equal("", answer);
            }, skip: tx && !ktls);

            string keyUpdate = $"tls ({mode}): a client's KeyUpdate keeps the connection, and its next request is answered";
            Action body = () =>
            {
                (string first, string second, string server) = KeyUpdateThenRequest(kernelTx, kernelRx);
                Assert.Equal("got one\n", first);

                // A KeyUpdate's first two bytes are 18 00, as a close_notify's are 01 00: only the record's type tells them apart.
                Assert.Equal("the client's close_notify False", server);
                Assert.True(second == "got two\n", $"no answer to the request sent after the KeyUpdate: [{second}]");
            };
            if (rx)
            {
                runner.Pending(keyUpdate, body, "#747: kTLS receive doesn't install the next key after a client's KeyUpdate",
                    failsWith: "after the KeyUpdate", skip: !ktls);
            }
            else
            {
                runner.Test(keyUpdate, body, skip: tx && !ktls);
            }
        }

        // The ring per connection has a recv handler of its own, which reads the close_notify and arms the recv again too.
        runner.Test("tls (kTLS both ways, ring per connection): a client that sends its request, then its close_notify, and reads on gets its answer, then the server's close_notify, and its FIN ends the connection", () =>
        {
            (string server, string answer, bool closeNotify, Reactor reactor) = HalfClose(kernelTx: true, kernelRx: true, OwnRings);
            Assert.Equal("7 bytes, then the end, the client's close_notify True, kTLS send True, receive True", server);
            Assert.Equal("answer to request", answer);
            Assert.True(closeNotify, "the answer ended without the server's close_notify");
            Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 10_000), "the client closed and its connection is still held");
        }, skip: !ktls || !TestServer.KernelAtLeast(6, 12));

        RegisterInAMove(runner, ktls);
        RegisterPastTheEnd(runner, ktls);
        RegisterAfterTheEnd(runner, ktls);
    }

    // What a connection whose client half-closed it leaves behind: what the client sends past its end, and the pooled
    // object the connection's next life gets.
    private static void RegisterAfterTheEnd(Runner runner, bool ktls)
    {
        // Data past the close_notify goes straight back on either ring. Queued instead, it would fill the receive queue and
        // end the connection under the answer, or, on a ring per connection, hold its buffers, and the recv that is to see
        // the client's FIN would wait for them.
        foreach ((string ring, ServerConfig config, bool skip) in new[] { ("shared ring", Shared, false), ("ring per connection", OwnRings, !TestServer.KernelAtLeast(6, 12)) })
        {
            ServerConfig served = config;
            runner.Test($"tls (kTLS both ways, {ring}): what a client sends after its close_notify is dropped: the handler still answers, and the client's close ends the connection", () =>
            {
                const int More = 200;
                var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
                var accepted = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
                var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                (int port, Reactor reactor) = Start(kernelTx: true, kernelRx: true, async (pipe, session) =>
                {
                    accepted.TrySetResult(pipe.Connection);
                    report.TrySetResult(await ReadToEnd(pipe, session));
                    await answer.Task;   // the client's data past its end comes in meanwhile
                    pipe.Output.Write("answer"u8);
                    await pipe.Output.FlushAsync();
                }, served);

                try
                {
                    using (RawTlsStream client = RawTlsStream.Connect(port, ownRecords: true))
                    {
                        client.Socket.ReceiveTimeout = 10_000;
                        Assert.Equal("ready\n", ReadUntil(client, "\n"));
                        Assert.True(accepted.Task.Wait(10_000), "the handler never got past its handshake");
                        TcpConnection conn = accepted.Task.Result;

                        client.SendRecord(23, "request"u8);
                        client.SendRecord(21, [1, 0]);   // close_notify
                        Assert.Equal("request, the client's close_notify True", report.Task.Wait(10_000) ? report.Task.Result : "no end");

                        byte[] data = new byte[1000];
                        for (int i = 0; i < More; i++)
                        {
                            client.SendRecord(23, data);
                        }
                        Assert.True(SpinWait.SpinUntil(() => Unread(conn.ClientFd) == 0, 10_000),
                            $"the server's reactor stopped reading what came past the close_notify: {Unread(conn.ClientFd)} bytes left");
                        answer.TrySetResult();

                        Assert.Equal("answer", ReadUntil(client, marker: null));
                        Assert.True(client.CloseNotify, "the answer ended without the server's close_notify");
                    }
                    Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 10_000), "the client closed and its connection is still held");
                }
                finally
                {
                    answer.TrySetResult();
                }
            }, skip: !ktls || skip);
        }

        // The end of the client's input belongs to one life of the pooled connection: the next starts with its input open.
        runner.Test("tls (kTLS both ways): the connection a client half-closed serves the next client its pooled object goes to", () =>
        {
            var served = new List<TcpConnection>();
            (int port, Reactor reactor) = Start(kernelTx: true, kernelRx: true, async (pipe, session) =>
            {
                lock (served)
                {
                    served.Add(pipe.Connection);
                }
                string got = await ReadToEnd(pipe, session);
                pipe.Output.Write(Encoding.ASCII.GetBytes($"answer to {got}"));
                await pipe.Output.FlushAsync();
            }, Shared);

            using (RawTlsStream first = ConnectReady(port))
            {
                first.Write("first"u8);
                first.SendCloseNotify();
                Assert.Equal("answer to first, the client's close_notify True", ReadUntil(first, marker: null));
            }
            Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 10_000), "the first client closed and its connection is still held");

            using (RawTlsStream second = RawTlsStream.Connect(port))
            {
                second.Socket.ReceiveTimeout = 10_000;
                Assert.Equal("ready\n", ReadUntil(second, "\n"));
                second.Write("second"u8);
                second.SendCloseNotify();
                Assert.Equal("answer to second, the client's close_notify True", ReadUntil(second, marker: null));
            }
            lock (served)
            {
                Assert.True(served.Count == 2 && ReferenceEquals(served[0], served[1]), "the second client wasn't given the first's pooled connection, so this proves nothing");
            }
        }, skip: !ktls);
    }

    // Under Rebalance a reactor begins a move right after a receive it weighed, the request's (Give), and cancels the recv.
    // A close_notify that came with the request ends that recv first, with EIO, in the same batch: the handler here begins
    // the move inline in the request's completion, as Give does, while its reactor is held until both records are in. The
    // move is then off, and a ring per connection gives back the group id it had reserved where it was going.
    private static void RegisterInAMove(Runner runner, bool ktls)
    {
        foreach ((string ring, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            runner.Test($"tls move (kTLS both ways, {ring}): a client's close_notify that ends the recv its connection's move is cancelling is read, the client is answered, and its FIN ends the connection", () =>
            {
                var reactors = new Reactor[2];
                var accepted = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
                var began = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
                TlsOptions options = Options(kernelTx: true, kernelRx: true);
                ServerConfig served = config();
                using var fleet = new MoveFleet(2, Ready(async (pipe, session) =>
                {
                    TcpConnection conn = pipe.Connection;
                    accepted.TrySetResult(conn);
                    var request = new StringBuilder();
                    while (true)
                    {
                        ReadResult read = await pipe.Input.ReadAsync();
                        foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                        {
                            request.Append(Encoding.ASCII.GetString(segment.Span));
                        }
                        pipe.Input.AdvanceTo(read.Buffer.End);
                        if (read.IsCompleted)
                        {
                            break;
                        }
                        if (!began.Task.IsCompleted)
                        {
                            Reactor here = Reactor.Current!;
                            began.TrySetResult(Moves.StartMove(here, conn, reactors[1 - here.ShardIndex]));
                        }
                    }
                    report.TrySetResult($"{request}, the client's close_notify {session.Closed}");
                    pipe.Output.Write(Encoding.ASCII.GetBytes($"answer to {request}"));
                    await pipe.Output.FlushAsync();
                }), served, (i, reactor) =>
                {
                    reactors[i] = reactor;
                    TlsService.Start(reactor, options);
                });

                string answer;
                bool closeNotify;
                Reactor target;
                using (RawTlsStream client = ConnectReady(fleet.Port))
                {
                    Assert.True(accepted.Task.Wait(10_000), "the handler never got past its handshake");
                    TcpConnection conn = accepted.Task.Result;
                    target = reactors[1 - conn.Reactor.ShardIndex];
                    using (Moves.Hold(conn.Reactor))
                    {
                        int before = Unread(conn.ClientFd);
                        client.Write("request"u8);
                        client.SendCloseNotify();
                        // TLS 1.3, AES-128-GCM: a record is its 5-byte header, the content, its type's byte and a 16-byte tag.
                        Assert.True(SpinWait.SpinUntil(() => Unread(conn.ClientFd) >= before + (5 + 7 + 1 + 16) + (5 + 2 + 1 + 16), 10_000),
                            "the request and the close_notify never both reached the server's socket");
                    }
                    answer = ReadUntil(client, marker: null);
                    closeNotify = client.CloseNotify;
                }

                Assert.True(began.Task.Wait(10_000) && began.Task.Result, "the move never began, so this proves nothing");
                Assert.Equal("request, the client's close_notify True", report.Task.Wait(10_000) ? report.Task.Result : "no end");
                Assert.Equal("answer to request", answer);
                Assert.True(closeNotify, "the answer ended without the server's close_notify");
                Assert.True(SpinWait.SpinUntil(() => fleet.Reactors.All(r => Moves.LiveOn(r) == 0), 10_000), "the client closed and its connection is still held");
                if (served.Incremental is { } incremental)
                {
                    Assert.Equal(incremental.MaxConnections, Moves.RoomOn(target));   // what the move reserved there is back
                }
            }, skip: !ktls || skip);
        }
    }

    // Under kTLS receive the kernel stops at each record that isn't application data until it is read, so a record after
    // the close_notify can't be dropped as data is: read, each would cost a recvmsg and a pass for as long as the handler
    // lives. The client is past its end, so the connection ends there. The client makes its own records: BoringSSL sends
    // none after its close_notify.
    private static void RegisterPastTheEnd(Runner runner, bool ktls)
    {
        runner.Test("tls (kTLS both ways): records a client sends after its close_notify end its connection at the first, rather than costing a recvmsg and a pass each", () =>
        {
            const int More = 100;
            var accepted = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var answered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int port = Start(kernelTx: true, kernelRx: true, async (pipe, session) =>
            {
                accepted.TrySetResult(pipe.Connection);
                report.TrySetResult(await ReadToEnd(pipe, session));
                await answered.Task;   // still answering, as far as the connection knows
            });

            try
            {
                using RawTlsStream client = RawTlsStream.Connect(port, ownRecords: true);
                client.Socket.ReceiveTimeout = 10_000;
                Assert.Equal("ready\n", ReadUntil(client, "\n"));
                Assert.True(accepted.Task.Wait(10_000), "the handler never got past its handshake");
                TcpConnection conn = accepted.Task.Result;

                client.SendRecord(23, "request"u8);
                client.SendRecord(21, [1, 0]);   // close_notify
                Assert.Equal("request, the client's close_notify True", report.Task.Wait(10_000) ? report.Task.Result : "no end");

                for (int i = 0; i < More; i++)
                {
                    client.SendRecord(21, [1, 0]);
                }
                Assert.True(SpinWait.SpinUntil(() => conn.IsClosed, 10_000),
                    $"the connection lives on, its reactor reading the records past the close_notify one by one: {Unread(conn.ClientFd)} of their {More * 24} bytes left");
            }
            finally
            {
                answered.TrySetResult();
            }
        }, skip: !ktls);

        // Data after a close_notify is ignored (RFC 8446 6.1): dropped as it comes, it fills no receive queue, which nothing
        // reads any more. Queued, RecvQueueEntries of it would end the connection, and the answer still to be written with it.
        runner.Test("tls (kTLS both ways): data a client sends after its close_notify is dropped, and the answer still goes out whole", () =>
        {
            const int More = 32;
            var accepted = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var answered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            (int port, _) = Start(kernelTx: true, kernelRx: true, async (pipe, session) =>
            {
                accepted.TrySetResult(pipe.Connection);
                report.TrySetResult(await ReadToEnd(pipe, session));
                await answered.Task;   // still answering, as far as the connection knows
                pipe.Output.Write("answer"u8);
                await pipe.Output.FlushAsync();
            }, SmallQueue);

            try
            {
                using RawTlsStream client = RawTlsStream.Connect(port, ownRecords: true);
                client.Socket.ReceiveTimeout = 10_000;
                Assert.Equal("ready\n", ReadUntil(client, "\n"));
                Assert.True(accepted.Task.Wait(10_000), "the handler never got past its handshake");
                TcpConnection conn = accepted.Task.Result;

                client.SendRecord(23, "request"u8);
                client.SendRecord(21, [1, 0]);   // close_notify
                Assert.Equal("request, the client's close_notify True", report.Task.Wait(10_000) ? report.Task.Result : "no end");

                // One receive each: the next goes once the server's recv has taken the last.
                int sent = 0;
                while (sent < More && !conn.IsClosed)
                {
                    client.SendRecord(23, "past the end"u8);
                    sent++;
                    Assert.True(SpinWait.SpinUntil(() => Unread(conn.ClientFd) == 0 || conn.IsClosed, 10_000), $"record {sent} past the end was never received");
                }
                Assert.True(!conn.IsClosed, $"the connection ended at record {sent} past the close_notify, with the answer still to come");

                answered.TrySetResult();
                Assert.Equal("answer", ReadUntil(client, marker: null));
                Assert.True(client.CloseNotify, "the answer ended without the server's close_notify");
            }
            finally
            {
                answered.TrySetResult();
            }
        }, skip: !ktls);

        // An alert record holds one alert, two bytes (RFC 8446 5.1): BoringSSL refuses any other as a decode error.
        runner.Test("tls (kTLS both ways): an alert record holding more than one alert isn't read as the client's close_notify", () =>
        {
            var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            int port = Start(kernelTx: true, kernelRx: true, async (pipe, session) =>
            {
                try
                {
                    report.TrySetResult(await ReadToEnd(pipe, session));
                }
                catch (Exception e)
                {
                    report.TrySetResult($"{e.GetType().Name}, the client's close_notify {session.Closed}");
                }
            });

            using RawTlsStream client = RawTlsStream.Connect(port, ownRecords: true);
            client.Socket.ReceiveTimeout = 10_000;
            Assert.Equal("ready\n", ReadUntil(client, "\n"));
            client.SendRecord(23, "request"u8);
            client.SendRecord(21, [1, 0, 1, 0]);   // two close_notify alerts in one record
            string server = report.Task.Wait(10_000) ? report.Task.Result : "no end";
            Assert.True(server.EndsWith("the client's close_notify False", StringComparison.Ordinal), $"the server read it as a close_notify: {server}");
        }, skip: !ktls);
    }

    // What the client sent, to the end of its input, and whether that end was its close_notify.
    private static async Task<string> ReadToEnd(TlsConnectionDualPipe pipe, TlsSession session)
    {
        var request = new StringBuilder();
        while (true)
        {
            ReadResult read = await pipe.Input.ReadAsync();
            foreach (ReadOnlyMemory<byte> segment in read.Buffer)
            {
                request.Append(Encoding.ASCII.GetString(segment.Span));
            }
            pipe.Input.AdvanceTo(read.Buffer.End);
            if (read.IsCompleted)
            {
                return $"{request}, the client's close_notify {session.Closed}";
            }
        }
    }

    private static readonly ServerConfig Shared = new()
    {
        RecvBufferSize = 4096,
        RecvSlots = 256,
        Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64 },
    };

    // A receive queue of 8 entries, which as many receives fill when nothing reads them.
    private static readonly ServerConfig SmallQueue = new()
    {
        RecvBufferSize = 4096,
        RecvSlots = 256,
        Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 8, RecvQueuePauseAt = 4, RecvQueueResumeAt = 2 },
    };

    private static readonly ServerConfig OwnRings = new()
    {
        Incremental = new IncrementalOptions { MaxConnections = 8, RecvSlots = 4, RecvBufferSize = 4096 },
        Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 8, RecvQueueEntries = 64 },
    };

    private const ulong Fionread = 0x541B;

    [DllImport("libc", SetLastError = true)]
    private static extern int ioctl(int fd, ulong request, out int value);

    // Bytes received on the socket that nothing has read yet.
    private static int Unread(int fd) => ioctl(fd, Fionread, out int waiting) == 0 ? waiting : -1;

    // A server that says it is ready once the handshake, and with it any kTLS handoff, is done: what the client sends after
    // that reaches the kernel's TLS, where the mode is kTLS receive.
    private static int Start(bool kernelTx, bool kernelRx, Func<TlsConnectionDualPipe, TlsSession, Task> part)
        => Start(kernelTx, kernelRx, part, Shared).Port;

    private static (int Port, Reactor Reactor) Start(bool kernelTx, bool kernelRx, Func<TlsConnectionDualPipe, TlsSession, Task> part,
        ServerConfig config)
    {
        TlsOptions options = Options(kernelTx, kernelRx);
        (int port, Reactor reactor, _) = TestServer.StartConfigured(Ready(part), config, r => TlsService.Start(r, options));
        return (port, reactor);
    }

    private static TlsOptions Options(bool kernelTx, bool kernelRx)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        return new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx, KernelRx = kernelRx };
    }

    private static Func<TcpConnection, Task> Ready(Func<TlsConnectionDualPipe, TlsSession, Task> part) => async connection =>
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

        await using var pipe = new TlsConnectionDualPipe(connection, session);
        pipe.Output.Write("ready\n"u8);
        await pipe.Output.FlushAsync();
        await part(pipe, session);
    };

    private static RawTlsStream ConnectReady(int port)
    {
        RawTlsStream client = RawTlsStream.Connect(port);
        client.Socket.ReceiveTimeout = 10_000;
        Assert.Equal("ready\n", ReadUntil(client, "\n"));
        return client;
    }

    // What the client reads until it has seen the marker, or without one until the stream ends.
    private static string ReadUntil(RawTlsStream client, string? marker)
    {
        var got = new StringBuilder();
        byte[] buffer = new byte[256];
        while (marker is null || !got.ToString().EndsWith(marker, StringComparison.Ordinal))
        {
            int n = client.Read(buffer);
            if (n <= 0)
            {
                break;
            }
            got.Append(Encoding.ASCII.GetString(buffer, 0, n));
        }
        return got.ToString();
    }

    // The client half-closes its TLS after its request; the handler reads to the end of its input, then answers. The client
    // has closed when this returns.
    private static (string Server, string Answer, bool CloseNotify, Reactor Reactor) HalfClose(bool kernelTx, bool kernelRx,
        ServerConfig config)
    {
        var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        (int port, Reactor reactor) = Start(kernelTx, kernelRx, async (pipe, session) =>
        {
            var request = new StringBuilder();
            while (true)
            {
                ReadResult read = await pipe.Input.ReadAsync();
                foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                {
                    request.Append(Encoding.ASCII.GetString(segment.Span));
                }
                pipe.Input.AdvanceTo(read.Buffer.End);
                if (read.IsCompleted)
                {
                    break;
                }
            }

            report.TrySetResult($"{request.Length} bytes, then the end, the client's close_notify {session.Closed}, kTLS send {session.KernelTx}, receive {session.KernelRx}");
            pipe.Output.Write(Encoding.ASCII.GetBytes($"answer to {request}"));
            await pipe.Output.FlushAsync();
        }, config);

        string answer;
        bool closeNotify;
        using (RawTlsStream client = ConnectReady(port))
        {
            client.Write("request"u8);
            client.SendCloseNotify();
            answer = ReadUntil(client, marker: null);
            closeNotify = client.CloseNotify;
        }
        string server = report.Task.Wait(10_000) ? report.Task.Result : "no end";
        return (server, answer, closeNotify, reactor);
    }

    // The client half-closes its TLS after its request; the handler reads the connection itself, decrypting through the
    // session, until the snapshot or the session says the input ended, then answers through the session.
    private static (string Server, string Answer, bool CloseNotify) RawHalfClose(bool kernelTx, bool kernelRx)
    {
        var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        TlsOptions options = Options(kernelTx, kernelRx);
        int port = TestServer.StartConfigured(async connection =>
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
                session.Write(connection, "ready\n"u8);
                await connection.FlushAsync();

                var request = new StringBuilder(Encoding.ASCII.GetString(session.DrainPlaintext()));
                bool inSnapshot;
                while (true)
                {
                    RecvSnapshot snapshot = await connection.ReadAsync();
                    while (connection.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (item.HasBuffer)
                        {
                            request.Append(Decrypt(session, item));
                            connection.ReturnBuffer(in item);
                        }
                    }
                    if (snapshot.IsClosed || session.Closed)
                    {
                        inSnapshot = snapshot.IsClosed;
                        break;
                    }
                }

                report.TrySetResult($"{request}, the end in the snapshot {inSnapshot}, the client's close_notify {session.Closed}, the connection closed {connection.IsClosed}");
                session.Write(connection, Encoding.ASCII.GetBytes($"answer to {request}"));
                await connection.FlushAsync();
            }
            finally
            {
                session.ShutdownWrite();   // close_notify, then the FIN
                session.Dispose();
            }
        }, Shared, r => TlsService.Start(r, options)).Port;

        using RawTlsStream client = ConnectReady(port);
        client.Write("request"u8);
        client.SendCloseNotify();
        string answer = ReadUntil(client, marker: null);
        string server = report.Task.Wait(10_000) ? report.Task.Result : "no end";
        return (server, answer, client.CloseNotify);
    }

    private static unsafe string Decrypt(TlsSession session, in SpscRecvRing.Item item)
        => Encoding.ASCII.GetString(session.Decrypt(item.Ptr, item.Len));

    // The request and the close_notify in one segment, so the recv's two completions, the request's and the EIO, come in one
    // batch; the handler answers inside the first and returns, and the pipe's end flushes the answer.
    private static (string Answer, bool CloseNotify) HalfCloseWithRequest(bool kernelTx, bool kernelRx)
    {
        int port = Start(kernelTx, kernelRx, async (pipe, _) =>
        {
            var request = new StringBuilder();
            while (request.Length < "request".Length)
            {
                ReadResult read = await pipe.Input.ReadAsync();
                foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                {
                    request.Append(Encoding.ASCII.GetString(segment.Span));
                }
                pipe.Input.AdvanceTo(read.Buffer.End);
                if (read.IsCompleted)
                {
                    break;
                }
            }
            pipe.Output.Write(Encoding.ASCII.GetBytes($"answer to {request}"));
        });

        using RawTlsStream client = ConnectReady(port);
        const int IPPROTO_TCP = 6, TCP_CORK = 3;
        client.Socket.SetRawSocketOption(IPPROTO_TCP, TCP_CORK, BitConverter.GetBytes(1));
        client.Write("request"u8);
        client.SendCloseNotify();
        client.Socket.SetRawSocketOption(IPPROTO_TCP, TCP_CORK, BitConverter.GetBytes(0));
        string answer = ReadUntil(client, marker: null);
        return (answer, client.CloseNotify);
    }

    // The client sends its request, then a fatal alert, and reads on: what the server made of its end, and what it answered.
    private static (string Server, string Answer) FatalAlert(bool kernelTx, bool kernelRx)
    {
        var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        int port = Start(kernelTx, kernelRx, async (pipe, session) =>
        {
            bool ended = false;
            try
            {
                while (!ended)
                {
                    ReadResult read = await pipe.Input.ReadAsync();
                    pipe.Input.AdvanceTo(read.Buffer.End);
                    ended = read.IsCompleted;
                }
            }
            catch (IOException)
            {
                // BoringSSL's reader faults on the alert
            }

            report.TrySetResult($"the client's close_notify {session.Closed}");
            if (ended)
            {
                pipe.Output.Write("answer"u8);
                await pipe.Output.FlushAsync();
            }
        });

        using RawTlsStream client = ConnectReady(port);
        client.Write("request"u8);
        client.SendFatalAlert(80);   // internal_error
        string answer = ReadUntil(client, marker: null);
        string server = report.Task.Wait(10_000) ? report.Task.Result : "no end";
        return (server, answer);
    }

    // One request answered, a KeyUpdate, then a second request: what the client got back before and after it, and what
    // the server made of the end of its input, which comes at the latest with the client's close.
    private static (string First, string Second, string Server) KeyUpdateThenRequest(bool kernelTx, bool kernelRx)
    {
        var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        int port = Start(kernelTx, kernelRx, async (pipe, session) =>
        {
            while (true)
            {
                ReadResult read = await pipe.Input.ReadAsync();
                ReadOnlySequence<byte> buffer = read.Buffer;
                while (buffer.PositionOf((byte)'\n') is { } end)
                {
                    string line = Encoding.ASCII.GetString(buffer.Slice(0, end));
                    pipe.Output.Write(Encoding.ASCII.GetBytes($"got {line}\n"));
                    await pipe.Output.FlushAsync();
                    buffer = buffer.Slice(buffer.GetPosition(1, end));
                }
                pipe.Input.AdvanceTo(buffer.Start, buffer.End);
                if (read.IsCompleted)
                {
                    report.TrySetResult($"the client's close_notify {session.Closed}");
                    return;
                }
            }
        });

        string first, second;
        using (RawTlsStream client = ConnectReady(port))
        {
            client.Write("one\n"u8);
            first = ReadUntil(client, "got one\n");
            client.KeyUpdate();
            client.Write("two\n"u8);
            second = ReadUntil(client, "got two\n");
        }
        string server = report.Task.Wait(10_000) ? report.Task.Result : "no end";
        return (first, second, server);
    }
}
