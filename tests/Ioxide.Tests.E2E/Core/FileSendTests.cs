using System.Collections;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using ioxide;
using ioxide.utils;
using Microsoft.Win32.SafeHandles;

namespace Ioxide.Tests;

/// <summary>
/// A file sent with <see cref="TcpConnection.SendFileAsync"/> over plain TCP: whole and in order between what is written
/// before it and after it, and never through the write buffer; to clients that read slowly, while the reactor serves
/// others; ended cleanly by a client's reset, an abort, the send clock and a reactor's stop, with no descriptor left open
/// and no pipe that held bytes given to the next file; the results it documents and what it refuses while it runs; asked
/// for on another thread; and a connection that doesn't move while it runs.
/// </summary>
/// <remarks>Under kTLS: the TLS suite's FileSendKtlsTests.</remarks>
internal static class FileSendTests
{
    private const int Slab = 4096;
    private const int EPIPE = 32, EBADF = 9, EINVAL = 22;

    // TcpConnection.FileSend's step while the pipe goes into the socket: a client that doesn't read holds it there, in the
    // splice's kernel worker, with the pipe still holding bytes.
    private const int Writing = 3;

    // Little, so a client that doesn't read fills the socket at once.
    private const int SmallSendBuffer = 16 * 1024;

    public static void Register(Runner runner)
    {
        RegisterWhole(runner);
        RegisterSlow(runner);
        RegisterEnds(runner);
        RegisterContract(runner);
        RegisterMove(runner);
    }

    private static void RegisterWhole(Runner runner)
    {
        runner.Test("file send: a file larger than the slab, the pipe and the socket buffers arrives whole and in order, between what was written before it and after it", () =>
        {
            byte[] content = Pattern(9 * 1024 * 1024 + 17, 1);
            using SafeFileHandle file = FileOf(content);
            FileServer server = Serve(_ => Fd(file));

            using Socket client = Connect(server.Port);
            Ask(client, "f", 0, content.Length);
            (byte[] body, long result) = Answer(client, content.Length);

            Assert.Equal((long)content.Length, result);
            AssertSame(content, body);
        });

        foreach ((string how, TcpOptions tcp) in new[]
                 {
                     ("spilled into segments past the slab", Config().Tcp! with { WriteOverflow = WriteOverflowStrategy.Segmented }),
                     ("sent zero-copy", Config().Tcp! with { ZeroCopySend = true }),
                 })
        {
            runner.Test($"file send: what was written before it goes out first when its flush is {how}, and the file follows", () =>
            {
                byte[] head = Pattern(3 * Slab + 1, 14);
                byte[] content = Pattern(2 * 1024 * 1024 + 7, 15);
                byte[] tail = Pattern(100, 16);
                using SafeFileHandle file = FileOf(content);
                var noted = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

                int port = TestServer.StartConfigured(async conn =>
                {
                    if (!await Requested(conn))
                    {
                        return;
                    }

                    try
                    {
                        conn.Write(head);
                        long sent = await conn.SendFileAsync(Fd(file), 0, content.Length);
                        conn.Write(tail);
                        await conn.FlushAsync();
                        noted.TrySetResult($"sent {sent}");
                    }
                    catch (Exception e)
                    {
                        noted.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
                    }
                    await Drain(conn);
                }, Config() with { Tcp = tcp }).Port;

                using Socket client = Connect(port);
                client.Send("go\n"u8);
                byte[] got = ReadExactly(client, head.Length + content.Length + tail.Length);

                Assert.True(noted.Task.Wait(30_000), "the handler never finished");
                Assert.Equal($"sent {content.Length}", noted.Task.Result);
                AssertSame([.. head, .. content, .. tail], got);
            });
        }

        runner.Test("file send: the file's bytes never pass through the write buffer: a file of 2048 slabs leaves it its size, where a file read of 16 grows it", () =>
        {
            byte[] content = Pattern(2048 * Slab, 2);
            using SafeFileHandle file = FileOf(content);
            var noted = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async conn =>
            {
                if (!await Requested(conn))
                {
                    return;   // the harness's readiness probe
                }

                try
                {
                    conn.Write("head\n"u8);
                    long sent = await conn.SendFileAsync(Fd(file), 0, content.Length);
                    int afterSend = conn.GetSpan(1).Length;

                    // The control: a file read into the buffer grows it, and the count below sees that.
                    int read = await conn.ReadFileAsync(Fd(file), 16 * Slab, 0);
                    conn.AdvanceWrite(read);
                    await conn.FlushAsync();
                    noted.TrySetResult($"sent {sent}, writable after it {afterSend} | read {read}, writable after it {conn.GetSpan(1).Length}");
                }
                catch (Exception e)
                {
                    noted.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
                }
                await Drain(conn);
            }, Config()).Port;

            using Socket client = Connect(port);
            client.Send("go\n"u8);
            byte[] got = ReadExactly(client, 5 + content.Length + 16 * Slab);

            Assert.True(noted.Task.Wait(30_000), "the handler never finished");
            Assert.Equal($"sent {content.Length}, writable after it {Slab} | read {16 * Slab}, writable after it {16 * Slab}", noted.Task.Result);
            AssertSame([.. "head\n"u8, .. content, .. content.AsSpan(0, 16 * Slab)], got);
        });
    }

    private static void RegisterSlow(Runner runner)
    {
        runner.Test("file send: clients that read slowly get the whole file, each send waiting in its splice's kernel worker while the reactor answers another", () =>
        {
            byte[] content = Pattern(3 * 1024 * 1024 + 5, 3);
            using SafeFileHandle file = FileOf(content);
            FileServer server = Serve(_ => Fd(file), SmallSendBuffer);

            Socket[] slow = [.. Enumerable.Range(0, 4).Select(_ => Connect(server.Port, receiveBuffer: 4096))];
            try
            {
                foreach (Socket client in slow)
                {
                    Ask(client, "f", 0, content.Length);
                }

                // Each splice into its full socket waits in its worker, which the reactor doesn't wait for.
                TcpConnection[] sending = server.TakeSending(slow.Length);
                Assert.True(SpinWait.SpinUntil(() => sending.All(conn => StepOf(conn) == Writing), 10_000),
                    $"not every send got to its socket: steps {string.Join(" ", sending.Select(StepOf))}");

                using (Socket other = Connect(server.Port))
                {
                    Ask(other, "f", 0, 1000);
                    (byte[] first, long answered) = Answer(other, 1000);
                    Assert.Equal(1000L, answered);
                    AssertSame(content.AsSpan(0, 1000).ToArray(), first);
                }

                foreach (Socket client in slow)
                {
                    (byte[] body, long result) = Answer(client, content.Length, chunk: 4096);
                    Assert.Equal((long)content.Length, result);
                    AssertSame(content, body);
                }
            }
            finally
            {
                foreach (Socket client in slow)
                {
                    client.Dispose();
                }
            }
        });
    }

    private static void RegisterEnds(Runner runner)
    {
        runner.Test("file send: a client that resets in the middle of a file ends cleanly: the send ends with -EPIPE, no descriptor stays open, and the pipe that held its bytes isn't given to the next file", () =>
        {
            byte[] content = Pattern(4 * 1024 * 1024 + 3, 4);
            using SafeFileHandle file = FileOf(content);
            FileServer server = Serve(_ => Fd(file), SmallSendBuffer);
            WholeFile(server, content);   // so the reactor keeps a pipe, which the count below has
            int before = FdCount.Stable();

            TcpConnection conn;
            using (Socket resetting = Connect(server.Port, receiveBuffer: 4096))
            {
                Ask(resetting, "f", 0, content.Length);
                conn = server.TakeSending(1)[0];
                Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Writing, 10_000), "the send never got to the socket");   // its pipe holds bytes
                resetting.LingerState = new LingerOption(true, 0);
            }

            // The caller hears of the end at once; the send is over, and its pipe given back or closed, once its splice is.
            Assert.Equal((long)-EPIPE, server.TakeResult());
            Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == 0, 10_000), "the send never ended");
            WholeFile(server, content);
            Assert.Equal(before, FdCount.Stable());
        });

        runner.Test("file send: an abort in the middle of a file ends it cleanly: its caller hears -EPIPE at once, the client gets a part of the file and then the FIN, and the next file arrives whole", () =>
        {
            byte[] content = Pattern(4 * 1024 * 1024 + 9, 5);
            using SafeFileHandle file = FileOf(content);
            FileServer server = Serve(_ => Fd(file), SmallSendBuffer);
            WholeFile(server, content);
            int before = FdCount.Stable();

            using (Socket client = Connect(server.Port, receiveBuffer: 4096))
            {
                Ask(client, "f", 0, content.Length);
                TcpConnection conn = server.TakeSending(1)[0];
                Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Writing, 10_000), "the send never got to the socket");

                conn.Abort();
                Assert.Equal((long)-EPIPE, server.TakeResult());   // while the client has read nothing more

                byte[] got = ReadToEnd(client);
                Assert.True(got.Length > 5 && got.Length < 5 + content.Length, $"the client got {got.Length} bytes of {5 + content.Length}");
                AssertSame([.. "head\n"u8, .. content.AsSpan(0, got.Length - 5)], got);
            }

            WholeFile(server, content);
            Assert.Equal(before, FdCount.Stable());
        });

        runner.Test("file send: a reactor's stop ends a file send waiting for room: its caller hears -EPIPE, the reactor stops, and none of its pipes stays open", () =>
        {
            byte[] content = Pattern(4 * 1024 * 1024 + 1, 6);
            using SafeFileHandle file = FileOf(content);
            int before = OpenPipes();
            FileServer server = Serve(_ => Fd(file), SmallSendBuffer);

            using Socket client = Connect(server.Port, receiveBuffer: 4096);
            Ask(client, "f", 0, content.Length);
            TcpConnection conn = server.TakeSending(1)[0];
            Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Writing, 10_000), "the send never got to the socket");
            WholeFile(server, content);   // beside it, through a pipe of its own that the reactor then keeps

            server.Reactor.Stop();
            Assert.True(server.Thread.Join(10_000), "the reactor never stopped");
            Assert.Equal((long)-EPIPE, server.TakeResult());
            Assert.Equal(before, OpenPipes());
        });
    }

    private static void RegisterContract(Runner runner)
    {
        runner.Test("file send: the results are as documented: a file shorter than asked sends what it has, an offset is where it starts, a bad descriptor is -EBADF, one the kernel can't splice from -EINVAL, and the connection serves on after each", () =>
        {
            byte[] content = Pattern(3000, 7);
            using SafeFileHandle file = FileOf(content);
            int directory = Native.open(Path.GetTempPath(), Native.O_RDONLY | Native.O_CLOEXEC, 0);
            Assert.True(directory >= 0, "the temporary directory couldn't be opened");
            try
            {
                FileServer server = Serve(name => name switch { "f" => Fd(file), "dir" => directory, _ => -1 });
                using Socket client = Connect(server.Port);

                var noted = new List<string>();
                foreach ((string name, long offset, long count, int expect) in new (string, long, long, int)[]
                         {
                             ("f", 0, 5000, 3000), ("f", 1000, 1500, 1500), ("f", 3000, 10, 0), ("f", 0, 0, 0),
                             ("bad", 0, 100, 0), ("dir", 0, 100, 0), ("f", 0, 3000, 3000),
                         })
                {
                    Ask(client, name, offset, count);
                    (byte[] body, long result) = Answer(client, expect);
                    bool same = body.AsSpan().SequenceEqual(content.AsSpan((int)Math.Min(offset, content.Length), expect));
                    noted.Add($"{name} {offset}+{count}: {result}{(same ? "" : " (other bytes)")}");
                }

                Assert.Equal(string.Join(" | ", "f 0+5000: 3000", "f 1000+1500: 1500", "f 3000+10: 0", "f 0+0: 0",
                    $"bad 0+100: {-EBADF}", $"dir 0+100: {-EINVAL}", "f 0+3000: 3000"), string.Join(" | ", noted));
            }
            finally
            {
                Native.close(directory);
            }
        });

        runner.Test("file send: a write made while the file goes out, past the flush of what was written before it, is refused", () =>
        {
            byte[] content = Pattern(2 * 1024 * 1024 + 13, 12);
            using SafeFileHandle file = FileOf(content);
            FileServer server = Serve(_ => Fd(file), SmallSendBuffer);

            using Socket client = Connect(server.Port, receiveBuffer: 4096);
            Ask(client, "f", 0, content.Length);
            TcpConnection conn = server.TakeSending(1)[0];
            Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Writing, 10_000), "the send never got to the socket");

            string write = "";
            Moves.On(server.Reactor, () =>
            {
                try
                {
                    conn.Write("x"u8);
                    write = "taken";
                }
                catch (InvalidOperationException e)
                {
                    write = $"refused ({e.Message})";
                }
            });
            (byte[] body, long result) = Answer(client, content.Length);

            Assert.Equal($"refused (Cannot write while flush is in progress.) | {content.Length}", $"{write} | {result}");
            AssertSame(content, body);
        });

        runner.Test("file send: TcpOptions.SendTimeoutMs ends a file send to a client that stopped reading, as it ends a flush", () =>
        {
            byte[] content = Pattern(4 * 1024 * 1024, 13);
            using SafeFileHandle file = FileOf(content);

            // The kernel's own timeout, which the option also sets, off on the socket: the sweep's clock alone can end it.
            FileServer server = Serve(_ => Fd(file), SmallSendBuffer, sendTimeoutMs: 1000, kernelTimeoutOff: true);
            using Socket client = Connect(server.Port, receiveBuffer: 4096);
            Ask(client, "f", 0, content.Length);
            TcpConnection conn = server.TakeSending(1)[0];
            Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Writing, 10_000), "the send never got to the socket");

            Assert.Equal((long)-EPIPE, server.TakeResult());
        });

        runner.Test("file send: a write, a flush, a file read and another file send are refused while one is in flight, a file send while a file read is, and each is taken once the other is done", () =>
        {
            byte[] content = Pattern(1024 * 1024, 8);
            using SafeFileHandle file = FileOf(content);
            int fd = Fd(file);
            var noted = new TaskCompletionSource<List<string>>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async conn =>
            {
                if (!await Requested(conn))
                {
                    return;
                }

                var notes = new List<string>();
                try
                {
                    conn.Write("head\n"u8);

                    // The handler runs on the reactor, which can't complete the send before the handler awaits it.
                    ValueTask<long> send = conn.SendFileAsync(fd, 0, content.Length);
                    Try(notes, "write", () => conn.Write("x"u8));
                    Try(notes, "flush", () => _ = conn.FlushAsync());
                    Try(notes, "file read", () => _ = conn.ReadFileAsync(fd, 10, 0));
                    Try(notes, "file send", () => _ = conn.SendFileAsync(fd, 0, 10));
                    notes.Add($"sent {await send}");

                    ValueTask<int> read = conn.ReadFileAsync(fd, 10, 0);
                    Try(notes, "file send during a file read", () => _ = conn.SendFileAsync(fd, 0, 10));
                    conn.AdvanceWrite(await read);
                    Try(notes, "negative offset", () => _ = conn.SendFileAsync(fd, -1, 10));
                    Try(notes, "negative count", () => _ = conn.SendFileAsync(fd, 0, -1));
                    notes.Add($"then sent {await conn.SendFileAsync(fd, 10, 20)}");
                }
                catch (Exception e)
                {
                    notes.Add($"threw {e.GetType().Name}: {e.Message}");
                }
                noted.TrySetResult(notes);
                await Drain(conn);
            }, Config()).Port;

            using Socket client = Connect(port);
            client.Send("go\n"u8);
            byte[] got = ReadExactly(client, 5 + content.Length + 10 + 20);

            Assert.True(noted.Task.Wait(30_000), "the handler never finished");
            Assert.Equal(string.Join(" | ",
                "write: refused (Cannot write while flush is in progress.)",
                "flush: refused (FlushAsync already in progress.)",
                "file read: refused (Cannot write while flush is in progress.)",
                "file send: refused (Cannot write while flush is in progress.)",
                $"sent {content.Length}",
                "file send during a file read: refused (A file read is in flight on this connection.)",
                "negative offset: refused (fileOffset)",
                "negative count: refused (count)",
                "then sent 20"), string.Join(" | ", noted.Task.Result));
            AssertSame([.. "head\n"u8, .. content, .. content.AsSpan(0, 10), .. content.AsSpan(10, 20)], got);
        });

        runner.Test("file send: one asked for on another thread starts on the connection's reactor, which sends it, and its caller resumes there", () =>
        {
            byte[] content = Pattern(2 * 1024 * 1024 + 1, 9);
            using SafeFileHandle file = FileOf(content);
            var accepted = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);

            (int port, Reactor reactor, Thread _) = TestServer.StartConfigured(async conn =>
            {
                if (await Requested(conn))
                {
                    accepted.TrySetResult(conn);
                    await Drain(conn);   // a read waits while the test thread sends
                }
            }, Config());

            using Socket client = Connect(port);
            client.Send("go\n"u8);
            Assert.True(accepted.Task.Wait(10_000), "the connection never reached its handler");
            TcpConnection conn = accepted.Task.Result;

            // Nothing written before it, so the file is all there is, and the reactor, held, can't start it yet.
            Task<string> resumed;
            int stepWhileHeld;
            using (Moves.Hold(reactor))
            {
                resumed = Resumed(conn.SendFileAsync(Fd(file), 0, content.Length), reactor);
                stepWhileHeld = StepOf(conn);
            }
            byte[] got = ReadExactly(client, content.Length);

            Assert.True(resumed.Wait(10_000), "the send never completed");
            Assert.Equal($"step while the reactor was held: 0 | sent {content.Length}, resumed on the reactor: True",
                $"step while the reactor was held: {stepWhileHeld} | {resumed.Result}");
            AssertSame(content, got);

            static async Task<string> Resumed(ValueTask<long> send, Reactor reactor)
            {
                long sent = await send;
                return $"sent {sent}, resumed on the reactor: {ReferenceEquals(Reactor.Current, reactor)}";
            }
        });
    }

    private static void RegisterMove(Runner runner)
    {
        runner.Test("file send: a connection doesn't move while it sends a file, the flush of what was written before it included, and moves once it is done", () =>
        {
            byte[] head = Pattern(2 * 1024 * 1024, 10);   // more than the socket and the client hold: its flush waits for the client
            byte[] content = Pattern(2 * 1024 * 1024 + 11, 11);
            using SafeFileHandle file = FileOf(content);
            var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            using var fleet = new MoveFleet(2, async conn =>
            {
                if (!await Requested(conn))
                {
                    return;
                }

                TcpSockets.SetSendBuffer(conn.ClientFd, SmallSendBuffer);
                conn.Write(head);
                ValueTask<long> send = conn.SendFileAsync(Fd(file), 0, content.Length);

                // A read waits beside the send, as a duplex protocol's does, so the connection is idle but for the send.
                RecvSnapshot next = await conn.ReadAsync();
                Discard(conn, next);
                long sent = await send;
                outcome.TrySetResult($"sent {sent}, read on reactor {Reactor.Current?.ShardIndex}");
                await Drain(conn);
            });

            (Socket client, TcpConnection conn) = fleet.Connect(fleet.A);
            client.Send("go\n"u8);
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn) && Moves.FlushOutstandingOf(conn), 10_000),
                $"the handler never waited in a read beside the send: {Moves.Describe(conn)}");
            Assert.True(Moves.Begin(conn, fleet.B, patient: true), "the move was refused");
            Moves.WaitFor(conn, Moves.Waiting);

            byte[] got = ReadExactly(client, head.Length + content.Length);
            Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 10_000), $"the connection never moved once its file was sent: {Moves.Describe(conn)}");
            client.Send("x"u8);

            Assert.True(outcome.Task.Wait(10_000), "the handler never finished");
            Assert.Equal($"sent {content.Length}, read on reactor 1", outcome.Task.Result);
            Assert.Equal("pipes kept by reactor 0: 1, by reactor 1: 0", $"pipes kept by reactor 0: {PipesOn(fleet.A)}, by reactor 1: {PipesOn(fleet.B)}");
            AssertSame([.. head, .. content], got);
        });
    }

    /// <summary>
    /// Each request "&lt;name&gt; &lt;offset&gt; &lt;count&gt;\n" is answered with "head\n", that much of the file the name
    /// gives by SendFileAsync, and "tail &lt;result&gt;\n".
    /// </summary>
    private sealed class FileServer
    {
        public int Port;
        public Reactor Reactor = null!;
        public Thread Thread = null!;
        public readonly BlockingCollection<TcpConnection> Sending = new();
        public readonly BlockingCollection<long> Results = new();

        // The next connections to start a send.
        public TcpConnection[] TakeSending(int count)
        {
            var taken = new TcpConnection[count];
            for (int i = 0; i < count; i++)
            {
                Assert.True(Sending.TryTake(out taken[i]!, 10_000), $"{i} of {count} sends started");
            }
            return taken;
        }

        public long TakeResult()
        {
            Assert.True(Results.TryTake(out long result, 10_000), "the send never ended");
            return result;
        }
    }

    // A send buffer given is set on each connection.
    private static FileServer Serve(Func<string, int> fdOf, int sendBuffer = 0, int sendTimeoutMs = 60_000, bool kernelTimeoutOff = false)
    {
        var server = new FileServer();
        (server.Port, server.Reactor, server.Thread) = TestServer.StartConfigured(async conn =>
        {
            if (sendBuffer > 0)
            {
                TcpSockets.SetSendBuffer(conn.ClientFd, sendBuffer);
            }
            if (kernelTimeoutOff)
            {
                int off = 0;
                Assert.True(setsockopt(conn.ClientFd, 6 /* IPPROTO_TCP */, 18 /* TCP_USER_TIMEOUT */, ref off, sizeof(int)) == 0, "TCP_USER_TIMEOUT");
            }

            var line = new StringBuilder();
            while (true)
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                foreach (string request in Lines(conn, snapshot, line))
                {
                    string[] words = request.Split(' ');
                    conn.Write("head\n"u8);
                    ValueTask<long> send = conn.SendFileAsync(fdOf(words[0]), long.Parse(words[1]), long.Parse(words[2]));
                    server.Sending.Add(conn);
                    long result = await send;
                    server.Results.Add(result);
                    conn.Write(Encoding.ASCII.GetBytes($"tail {result}\n"));
                    await conn.FlushAsync();
                }

                if (snapshot.IsClosed)
                {
                    return;
                }
            }
        }, Config(sendTimeoutMs));
        return server;
    }

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int setsockopt(int fd, int level, int name, ref int value, int length);

    // A client gets the whole file, and the server's send says so.
    private static void WholeFile(FileServer server, byte[] content)
    {
        using Socket client = Connect(server.Port);
        Ask(client, "f", 0, content.Length);
        (byte[] body, long result) = Answer(client, content.Length);
        Assert.Equal((long)content.Length, result);
        AssertSame(content, body);
        server.TakeSending(1);
        Assert.Equal((long)content.Length, server.TakeResult());
    }

    private static ServerConfig Config(int sendTimeoutMs = 60_000) => new()
    {
        RecvBufferSize = 4096, RecvSlots = 64,
        Tcp = new TcpOptions { WriteSlabSize = Slab, PoolMax = 8, RecvQueueEntries = 64, SendTimeoutMs = sendTimeoutMs },
    };

    private static List<string> Lines(TcpConnection conn, RecvSnapshot snapshot, StringBuilder line)
    {
        var lines = new List<string>();
        while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
        {
            if (!item.HasBuffer)
            {
                continue;
            }
            foreach (byte b in item.AsSpan())
            {
                if (b == (byte)'\n')
                {
                    lines.Add(line.ToString());
                    line.Clear();
                }
                else
                {
                    line.Append((char)b);
                }
            }
            conn.ReturnBuffer(in item);
        }
        return lines;
    }

    // Waits for the client's first bytes, and hands back their buffers: false for a client that sent none, as the harness's
    // readiness probe.
    private static async Task<bool> Requested(TcpConnection conn) => Discard(conn, await conn.ReadAsync());

    private static bool Discard(TcpConnection conn, RecvSnapshot snapshot)
    {
        bool any = false;
        while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
        {
            if (item.HasBuffer)
            {
                any = true;
                conn.ReturnBuffer(in item);
            }
        }
        return any;
    }

    // Holds the connection until the client's end.
    private static async Task Drain(TcpConnection conn)
    {
        RecvSnapshot snapshot;
        do
        {
            snapshot = await conn.ReadAsync();
            Discard(conn, snapshot);
        }
        while (!snapshot.IsClosed);
    }

    private static void Try(List<string> notes, string what, Action call)
    {
        try
        {
            call();
            notes.Add($"{what}: taken");
        }
        catch (ArgumentOutOfRangeException e)
        {
            notes.Add($"{what}: refused ({e.ParamName})");
        }
        catch (InvalidOperationException e)
        {
            notes.Add($"{what}: refused ({e.Message})");
        }
    }

    private static Socket Connect(int port, int receiveBuffer = 0)
    {
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true, ReceiveTimeout = 30_000 };
        if (receiveBuffer > 0)
        {
            client.ReceiveBufferSize = receiveBuffer;   // before the connect, so the window is small from the start
        }
        client.Connect(IPAddress.Loopback, port);
        return client;
    }

    private static void Ask(Socket client, string name, long offset, long count)
        => client.Send(Encoding.ASCII.GetBytes($"{name} {offset} {count}\n"));

    // "head\n", the expected bytes of the file, and the tail: those bytes, and the result the tail gives.
    private static (byte[] Body, long Result) Answer(Socket client, int expect, int chunk = 1 << 20)
    {
        Assert.Equal("head\n", Encoding.ASCII.GetString(ReadExactly(client, 5)));
        byte[] body = ReadExactly(client, expect, chunk);

        var tail = new StringBuilder();
        byte[] one = new byte[1];
        while (true)
        {
            Assert.True(client.Receive(one) == 1, $"the connection ended in the tail '{tail}'");
            if (one[0] == (byte)'\n')
            {
                break;
            }
            tail.Append((char)one[0]);
        }
        Assert.True(tail.ToString().StartsWith("tail ", StringComparison.Ordinal), $"not a tail: '{tail}'");
        return (body, long.Parse(tail.ToString(5, tail.Length - 5)));
    }

    private static byte[] ReadExactly(Socket client, int length, int chunk = 1 << 20)
    {
        byte[] got = new byte[length];
        for (int at = 0; at < length;)
        {
            int n = client.Receive(got, at, Math.Min(chunk, length - at), SocketFlags.None);
            Assert.True(n > 0, $"the connection ended after {at} of {length} bytes");
            at += n;
        }
        return got;
    }

    private static byte[] ReadToEnd(Socket client)
    {
        var got = new MemoryStream();
        byte[] buffer = new byte[64 * 1024];
        int n;
        while ((n = client.Receive(buffer)) > 0)
        {
            got.Write(buffer, 0, n);
        }
        return got.ToArray();
    }

    private static void AssertSame(byte[] expected, byte[] actual)
    {
        int at = expected.AsSpan().CommonPrefixLength(actual);
        Assert.True(at == expected.Length && at == actual.Length,
            $"{actual.Length} bytes where {expected.Length} were sent, the first difference at {at}");
    }

    // A byte that depends on the whole position, so a part of the file sent twice or out of order, however far apart,
    // doesn't compare equal.
    private static byte[] Pattern(int length, int seed)
    {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++)
        {
            bytes[i] = (byte)(((uint)i * 2654435761u >> 24) ^ (uint)seed);
        }
        return bytes;
    }

    // A file holding `content`, already unlinked: the descriptor is all a send needs, and nothing is left behind.
    private static SafeFileHandle FileOf(byte[] content)
    {
        string path = Path.Combine(Path.GetTempPath(), $"ioxide-e2e-file-send-{Environment.ProcessId}-{Guid.NewGuid():N}");
        File.WriteAllBytes(path, content);
        SafeFileHandle file = File.OpenHandle(path);
        File.Delete(path);
        return file;
    }

    private static int Fd(SafeFileHandle file) => (int)file.DangerousGetHandle();

    // Where a connection's file send is (TcpConnection.FileSend), 0 for none.
    private static int StepOf(TcpConnection conn)
    {
        object? send = typeof(TcpConnection).GetField("_fileSend", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(conn);
        return send is null ? 0 : (int)send.GetType().GetField("_step", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(send)!;
    }

    // The empty pipes a reactor keeps for the next file send.
    private static int PipesOn(Reactor reactor)
        => typeof(Reactor).GetField("_pipes", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(reactor) is ICollection pipes ? pipes.Count : 0;

    // The process's descriptors that are pipes, once their number has settled.
    private static int OpenPipes()
    {
        static int Count() => new DirectoryInfo("/proc/self/fd").EnumerateFileSystemInfos()
            .Count(fd => fd.LinkTarget?.StartsWith("pipe:", StringComparison.Ordinal) == true);

        int previous = Count();
        for (int i = 0; i < 50; i++)
        {
            Thread.Sleep(100);
            int now = Count();
            if (now == previous)
            {
                return now;
            }
            previous = now;
        }
        return previous;
    }
}
