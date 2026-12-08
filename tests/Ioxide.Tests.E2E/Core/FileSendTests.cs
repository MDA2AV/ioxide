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
/// others, and through steps a send timeout cuts short; ended cleanly by a client's reset (before the file starts too),
/// an abort, a socket that refuses it, the send clock and a reactor's stop, with no descriptor left open and no pipe that
/// held bytes given to the next file; a clock restarted by each step, so a long download to a client that reads goes on;
/// the results it documents and what it refuses while it runs; its pipes, one per send, at most a reactor's cap of them,
/// and none inherited; asked for on another thread, its reactor stopped or not; and a connection that doesn't move while
/// it runs.
/// </summary>
/// <remarks>Under kTLS: the TLS suite's FileSendKtlsTests.</remarks>
internal static class FileSendTests
{
    private const int Slab = 4096;
    private const int EPIPE = 32, EBADF = 9, EINVAL = 22, EAGAIN = 11;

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
        RegisterCutShort(runner);
        RegisterRefused(runner);
        RegisterPipes(runner);
        RegisterClockAndStop(runner);
    }

    // TcpConnection.FileSend's step while it waits on the ring for room in the socket.
    private const int Waiting = 4;

    private static void RegisterCutShort(Runner runner)
    {
        runner.Test("file send: a splice that the socket's send timeout cuts short, or that finds no room at all, waits on the ring for room and goes on, and the file arrives whole", () =>
        {
            byte[] content = Pattern(1024 * 1024 + 33, 17);
            using SafeFileHandle file = FileOf(content);
            var started = new TaskCompletionSource<(TcpConnection, int)>(TaskCreationOptions.RunContinuationsAsynchronously);
            var noted = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async conn =>
            {
                if (!await Requested(conn))
                {
                    return;
                }

                TcpSockets.SetSendBuffer(conn.ClientFd, SmallSendBuffer);
                Assert.True(setsockopt(conn.ClientFd, SOL_SOCKET, SO_SNDTIMEO, [0, 20_000], 16) == 0, "SO_SNDTIMEO");
                int filled = FillSocket(conn.ClientFd);   // the socket is full when the file starts
                ValueTask<long> send = conn.SendFileAsync(Fd(file), 0, content.Length);
                started.TrySetResult((conn, filled));
                noted.TrySetResult($"sent {await send}");
                await Drain(conn);
            }, Config()).Port;

            using Socket client = Connect(port, receiveBuffer: 4096);
            client.ReceiveTimeout = 10_000;
            client.Send("go\n"u8);
            Assert.True(started.Task.Wait(10_000), "the send never started");
            (TcpConnection conn, int filled) = started.Task.Result;

            // No room at all: the first splice into the socket moves nothing, and the send waits on the ring.
            Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Waiting, 10_000), $"the send never waited on the ring: step {StepOf(conn)}");

            // Room for a part of the step: that part goes, the rest of the step waits on the ring again.
            byte[] filler = ReadExactly(client, filled, chunk: 4096);
            Assert.True(SpinWait.SpinUntil(() => SentOf(conn) > 0 && StepOf(conn) == Waiting, 10_000),
                $"no step was cut short: step {StepOf(conn)}, {SentOf(conn)} bytes sent");

            byte[] body = ReadExactly(client, content.Length, chunk: 4096);
            Assert.True(noted.Task.Wait(10_000), "the send never completed");
            Assert.Equal($"sent {content.Length}", noted.Task.Result);
            Assert.True(filler.All(b => b == Filler), "what filled the socket came back changed");
            AssertSame(content, body);
        });
    }

    private static void RegisterRefused(Runner runner)
    {
        runner.Test("file send: a client that resets while what was written before the file still goes out ends the send before the file starts: its caller hears -EPIPE, nothing of the file is read, and the connection's next life is served whole", () =>
        {
            byte[] head = Pattern(2 * 1024 * 1024, 25);   // more than the socket and the client hold: its flush waits for the client
            byte[] content = Pattern(1024 * 1024 + 3, 26);
            using SafeFileHandle file = FileOf(content);
            var sending = new BlockingCollection<TcpConnection>();
            var results = new BlockingCollection<string>();

            (int port, Reactor reactor, Thread _) = TestServer.StartConfigured(async conn =>
            {
                if (!await Requested(conn))
                {
                    return;
                }

                TcpSockets.SetSendBuffer(conn.ClientFd, SmallSendBuffer);
                conn.Write(head);
                ValueTask<long> send = conn.SendFileAsync(Fd(file), 0, content.Length);
                sending.Add(conn);
                results.Add($"sent {await send}");
                await Drain(conn);
            }, Config());

            TcpConnection conn;
            using (Socket resetting = Connect(port, receiveBuffer: 4096))
            {
                resetting.Send("go\n"u8);
                Assert.True(sending.TryTake(out conn!, 10_000), "the send never started");
                Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == 1 && FlushArmedOf(conn) == 2, 10_000),
                    $"the flush before the file never reached the kernel: step {StepOf(conn)}, flush {FlushArmedOf(conn)}");
                resetting.LingerState = new LingerOption(true, 0);
            }

            Assert.True(results.TryTake(out string? first, 10_000), "the send never ended");
            Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 10_000), $"the connection was never let go: {Moves.LiveOn(reactor)} live");
            Assert.Equal($"sent {-EPIPE}, step 0, file read to 0, 1 pipe kept",
                $"{first}, step {StepOf(conn)}, file read to {OffsetOf(conn)}, {PipesOn(reactor)} pipe kept");

            using Socket next = Connect(port);
            next.Send("go\n"u8);
            byte[] got = ReadExactly(next, head.Length + content.Length);
            Assert.True(results.TryTake(out string? second, 10_000), "the next send never ended");
            Assert.Equal($"sent {content.Length}", second);
            AssertSame([.. head, .. content], got);
        });

        runner.Test("file send: a socket that stops taking the file's bytes, its receive side still open, ends the connection as a failed send does: the caller hears -EPIPE and the read waiting beside it ends", () =>
        {
            byte[] content = Pattern(2 * 1024 * 1024 + 19, 18);
            using SafeFileHandle file = FileOf(content);
            var started = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            var noted = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async conn =>
            {
                if (!await Requested(conn))
                {
                    return;
                }

                try
                {
                    TcpSockets.SetSendBuffer(conn.ClientFd, SmallSendBuffer);
                    conn.Write("head\n"u8);
                    ValueTask<long> send = conn.SendFileAsync(Fd(file), 0, content.Length);
                    started.TrySetResult(conn);
                    noted.TrySetResult($"sent {await send}");
                    await Drain(conn);   // sends nothing more: only the connection's end wakes it
                }
                finally
                {
                    ended.TrySetResult();
                }
            }, Config()).Port;

            using Socket client = Connect(port, receiveBuffer: 4096);
            client.Send("go\n"u8);
            Assert.True(started.Task.Wait(10_000), "the send never started");
            TcpConnection conn = started.Task.Result;
            Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Writing, 10_000), "the send never got to the socket");

            // The socket refuses the rest of the file, as one whose sending side fails does; nothing reaches its receive side.
            Assert.True(shutdown(conn.ClientFd, SHUT_WR) == 0, "shutdown");

            Assert.True(noted.Task.Wait(10_000), "the send never ended");
            Assert.Equal($"sent {-EPIPE}", noted.Task.Result);
            Assert.True(ended.Task.Wait(10_000), "the read waiting beside the send never ended: the connection was left open");
        });
    }

    private static void RegisterPipes(Runner runner)
    {
        runner.Test("file send: a send that needs no pipe, after one that had one, gives none back: two sends at once then each splice through a pipe of their own", () =>
        {
            byte[] content = Pattern(2 * 1024 * 1024 + 29, 23);
            using SafeFileHandle file = FileOf(content);
            FileServer server = Serve(_ => Fd(file), SmallSendBuffer);

            using (Socket first = Connect(server.Port))
            {
                foreach (int count in new[] { 1000, 0 })
                {
                    Ask(first, "f", 0, count);
                    (byte[] body, long result) = Answer(first, count);
                    Assert.Equal((long)count, result);
                    AssertSame(content.AsSpan(0, count).ToArray(), body);
                    server.TakeSending(1);
                    server.TakeResult();
                }
            }
            int kept = PipesOn(server.Reactor);

            using Socket a = Connect(server.Port, receiveBuffer: 4096);
            using Socket b = Connect(server.Port, receiveBuffer: 4096);
            a.ReceiveTimeout = b.ReceiveTimeout = 10_000;
            Ask(a, "f", 0, content.Length);
            TcpConnection sending = server.TakeSending(1)[0];
            Assert.True(SpinWait.SpinUntil(() => StepOf(sending) == Writing, 10_000), "the first send never got to its socket");
            Ask(b, "f", 0, content.Length);
            server.TakeSending(1);

            var noted = new List<string>();
            foreach (Socket client in new[] { a, b })
            {
                try
                {
                    (byte[] body, long result) = Answer(client, content.Length, chunk: 64 * 1024);
                    noted.Add($"{result}{(body.AsSpan().SequenceEqual(content) ? "" : " (other bytes)")}");
                }
                catch (Exception e)
                {
                    noted.Add($"cut short ({e.Message})");
                }
            }
            Assert.Equal($"kept 1 | {content.Length} | {content.Length}", $"kept {kept} | {string.Join(" | ", noted)}");
        });

        runner.Test("file send: with no descriptor left for its pipe it answers -EMFILE, and the connection serves on", () =>
        {
            byte[] content = Pattern(5000, 22);
            using SafeFileHandle file = FileOf(content);
            FileServer server = Serve(_ => Fd(file));   // a reactor of its own, which keeps no pipe yet
            using Socket client = Connect(server.Port);

            // Served through no pipe: the connection is the server's before the limit drops.
            Ask(client, "f", 0, 0);
            Assert.Equal(0L, Answer(client, 0).Result);
            server.TakeSending(1);
            server.TakeResult();

            ulong[] limit = new ulong[2];
            Assert.True(getrlimit(RLIMIT_NOFILE, limit) == 0, "getrlimit");
            ulong soft = limit[0];
            long refused;
            try
            {
                // The lowest number free is the limit: no descriptor can be made.
                int probe = Native.open("/dev/null", Native.O_RDONLY | Native.O_CLOEXEC, 0);
                Native.close(probe);
                limit[0] = (ulong)probe;
                Assert.True(setrlimit(RLIMIT_NOFILE, limit) == 0, "setrlimit");
                Ask(client, "f", 0, content.Length);
                refused = Answer(client, 0).Result;
            }
            finally
            {
                limit[0] = soft;
                setrlimit(RLIMIT_NOFILE, limit);
            }
            server.TakeSending(1);
            server.TakeResult();
            Assert.Equal((long)-EMFILE, refused);

            Ask(client, "f", 0, content.Length);
            (byte[] body, long result) = Answer(client, content.Length);
            Assert.Equal((long)content.Length, result);
            AssertSame(content, body);
        });

        runner.Test("file send: a child process inherits none of the pipes a reactor keeps for file sends", () =>
        {
            byte[] content = Pattern(100_000, 21);
            using SafeFileHandle file = FileOf(content);
            FileServer server = Serve(_ => Fd(file));
            WholeFile(server, content);   // the reactor keeps the pipe it sent through

            string[] kept = PipeFdsOn(server.Reactor).Select(ExecInheritance.Target).ToArray();
            Assert.True(kept.Length == 2 && kept.All(t => t.StartsWith("pipe:[", StringComparison.Ordinal)),
                $"the reactor keeps {string.Join(", ", kept)}, so nothing was tested");

            // The control: a pipe made without close-on-exec is inherited, so a leak would be seen.
            int[] plain = new int[2];
            Assert.True(pipe2(plain, 0) == 0, "pipe2");
            string control = ExecInheritance.Target(plain[0]);
            HashSet<string> held;
            try
            {
                held = ExecInheritance.HeldByChild();
            }
            finally
            {
                Native.close(plain[0]);
                Native.close(plain[1]);
            }
            Assert.True(held.Contains(control), "control: the child did not inherit a plain pipe, so a leak would go unseen");
            Assert.True(!kept.Any(held.Contains), "the child inherited the reactor's pipe");
        });
    }

    private static void RegisterClockAndStop(Runner runner)
    {
        runner.Test("file send: a client that reads steadily gets the whole file, however long the whole takes: TcpOptions.SendTimeoutMs runs from the file's last progress", () =>
        {
            byte[] content = Pattern(4 * 1024 * 1024 + 41, 24);
            using SafeFileHandle file = FileOf(content);
            // The kernel's own timeout off on the socket, so the sweep's clock alone could end it.
            FileServer server = Serve(_ => Fd(file), SmallSendBuffer, sendTimeoutMs: 1000, kernelTimeoutOff: true);

            // 64 KiB every 50 ms: the file takes some three times the send clock, and no wait for the client nears it.
            using Socket client = Connect(server.Port, receiveBuffer: 4096);
            Ask(client, "f", 0, content.Length);
            Assert.Equal("head\n", Encoding.ASCII.GetString(ReadExactly(client, 5)));
            var watch = System.Diagnostics.Stopwatch.StartNew();
            byte[] body = new byte[content.Length];
            for (int at = 0; at < body.Length;)
            {
                int n = Math.Min(64 * 1024, body.Length - at);
                ReadExactly(client, n).CopyTo(body, at);
                at += n;
                Thread.Sleep(50);
            }
            long took = watch.ElapsedMilliseconds;

            Assert.True(took > 2000, $"the file took {took} ms, not past the send clock, so nothing was tested");
            Assert.Equal((long)content.Length, server.TakeResult());
            AssertSame(content, body);
        });

        runner.Test("file send: with nothing written before it, its send clock starts with the file, not at the connection's last send", () =>
        {
            byte[] content = Pattern(2 * 1024 * 1024 + 23, 19);
            using SafeFileHandle file = FileOf(content);
            var started = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            var noted = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async conn =>
            {
                if (!await Requested(conn))
                {
                    return;
                }

                TcpSockets.SetSendBuffer(conn.ClientFd, SmallSendBuffer);
                ValueTask<long> send = conn.SendFileAsync(Fd(file), 0, content.Length);   // the connection's first send
                started.TrySetResult(conn);
                noted.TrySetResult($"sent {await send}");
                await Drain(conn);
            }, Config(2000)).Port;   // a clock shorter than any host has been up: judged from 0, the send is cut

            using Socket client = Connect(port, receiveBuffer: 4096);
            client.Send("go\n"u8);
            Assert.True(started.Task.Wait(10_000), "the send never started");
            TcpConnection conn = started.Task.Result;

            // The sweep looks at the send while the client reads nothing: it judges it by the file's clock, or cuts it.
            Assert.True(SpinWait.SpinUntil(() => FlushSeenMsOf(conn) != 0 || noted.Task.IsCompleted, 10_000), "no sweep looked at the send");

            byte[] got = ReadExactly(client, content.Length);
            Assert.True(noted.Task.Wait(10_000), "the send never completed");
            Assert.Equal($"sent {content.Length}", noted.Task.Result);
            AssertSame(content, got);
        });

        runner.Test("file send: asked for on another thread once the connection's reactor has stopped, it answers -EPIPE", () =>
        {
            byte[] content = Pattern(1000, 20);
            using SafeFileHandle file = FileOf(content);
            var accepted = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);

            (int port, Reactor reactor, Thread thread) = TestServer.StartConfigured(async conn =>
            {
                if (await Requested(conn))
                {
                    accepted.TrySetResult(conn);
                    await Drain(conn);
                }
            }, Config());

            using Socket client = Connect(port);
            client.Send("go\n"u8);
            Assert.True(accepted.Task.Wait(10_000), "the connection never reached its handler");
            reactor.Stop();
            Assert.True(thread.Join(10_000), "the reactor never stopped");

            Task<long> send = accepted.Task.Result.SendFileAsync(Fd(file), 0, content.Length).AsTask();
            string outcome;
            try
            {
                outcome = send.Wait(10_000) ? $"answered {send.Result}" : "never answered";
            }
            catch (AggregateException e)
            {
                outcome = $"threw {e.InnerException?.GetType().Name}";
            }
            Assert.Equal($"answered {-EPIPE}", outcome);
        });
    }

    private const int EMFILE = 24;
    private const int SOL_SOCKET = 1, SO_SNDTIMEO = 21, SHUT_WR = 1, RLIMIT_NOFILE = 7;
    private const int MSG_DONTWAIT = 0x40, MSG_EOR = 0x80, MSG_NOSIGNAL = 0x4000;
    private const byte Filler = 0xA5;

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int setsockopt(int fd, int level, int name, long[] timeval, int length);

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern nint send(int fd, byte[] buffer, nint length, int flags);

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int shutdown(int fd, int how);

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int getrlimit(int resource, ulong[] limit);

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int setrlimit(int resource, ulong[] limit);

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int pipe2(int[] fds, int flags);

    // Nonblocking sends straight to the socket until it takes no more: the bytes sent. Each ends a record (MSG_EOR), so
    // the next send can't add to the last segment either: one finds no room at all.
    private static int FillSocket(int fd)
    {
        byte[] filler = new byte[64 * 1024];
        Array.Fill(filler, Filler);
        int total = 0;
        nint sent;
        while ((sent = send(fd, filler, filler.Length, MSG_DONTWAIT | MSG_NOSIGNAL | MSG_EOR)) > 0)
        {
            total += (int)sent;
        }
        return total;
    }

    // The file's bytes a connection's file send has put in its socket so far.
    private static long SentOf(TcpConnection conn)
    {
        object? send = typeof(TcpConnection).GetField("_fileSend", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(conn);
        return send is null ? 0 : (long)send.GetType().GetField("_sent", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(send)!;
    }

    // Where a connection's file send reads its file next: the offset asked for, until a step reads it.
    private static long OffsetOf(TcpConnection conn)
    {
        object? send = typeof(TcpConnection).GetField("_fileSend", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(conn);
        return send is null ? 0 : (long)send.GetType().GetField("_offset", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(send)!;
    }

    // 0 no flush, 1 armed, 2 with the kernel.
    private static int FlushArmedOf(TcpConnection conn)
        => (int)typeof(TcpConnection).GetField("_flushArmed", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(conn)!;

    // When a sweep last saw the connection sending, 0 for never.
    private static long FlushSeenMsOf(TcpConnection conn)
        => (long)typeof(TcpConnection).GetField("FlushSeenMs", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(conn)!;

    // The descriptors of the pipes a reactor keeps for the next file send.
    private static int[] PipeFdsOn(Reactor reactor)
    {
        var fds = new List<int>();
        if (typeof(Reactor).GetField("_pipes", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(reactor) is IEnumerable pipes)
        {
            foreach (object pipe in pipes)
            {
                fds.Add((int)pipe.GetType().GetProperty("Read")!.GetValue(pipe)!);
                fds.Add((int)pipe.GetType().GetProperty("Write")!.GetValue(pipe)!);
            }
        }
        return [.. fds];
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

        runner.Test("file send: clients that don't read hold at most as many io-wq workers as a reactor has file sends in flight: the send past them is answered -EAGAIN at once, nothing sent, and a pipe a reset gives up is taken by the next", () =>
        {
            byte[] content = Pattern(4 * 1024 * 1024 + 21, 18);
            using SafeFileHandle file = FileOf(content);
            FileServer server = Serve(_ => Fd(file), SmallSendBuffer);
            int most = MaxPipes();
            int blockedBefore = BlockedWorkers();

            Socket[] slow = [.. Enumerable.Range(0, most).Select(_ => Connect(server.Port, receiveBuffer: 4096))];
            try
            {
                foreach (Socket client in slow)
                {
                    Ask(client, "f", 0, content.Length);
                }
                TcpConnection[] sending = server.TakeSending(most);
                Assert.True(SpinWait.SpinUntil(() => sending.All(conn => StepOf(conn) == Writing)
                        && BlockedWorkers() - blockedBefore >= most, 10_000),
                    $"not every send waits in a worker: steps {string.Join(" ", sending.Select(StepOf))}, {BlockedWorkers() - blockedBefore} workers");

                // One more that doesn't read either: its send gets no pipe, so no worker, and is answered at once.
                using Socket past = Connect(server.Port, receiveBuffer: 4096);
                Ask(past, "f", 0, content.Length);
                server.TakeSending(1);
                bool answered = server.Results.TryTake(out long result, 5_000);
                string staged = answered && server.Staged.TryTake(out int bytes, 0) ? $"{bytes} bytes staged" : "?";
                Assert.Equal($"answered {-EAGAIN}, 5 bytes staged, {most} workers wait",
                    $"{(answered ? $"answered {result}" : "unanswered")}, {staged}, {BlockedWorkers() - blockedBefore} workers wait");

                // Its head, still staged at the answer, went out with the tail.
                (byte[] none, long told) = Answer(past, 0);
                Assert.Equal($"0 bytes, {-EAGAIN}", $"{none.Length} bytes, {told}");

                // A reset closes the pipe that held its bytes, and the next send makes one in its place.
                slow[0].LingerState = new LingerOption(true, 0);
                slow[0].Dispose();
                Assert.Equal((long)-EPIPE, server.TakeResult());
                Assert.True(SpinWait.SpinUntil(() => StepOf(sending[0]) == 0, 10_000), "the reset send never ended");
                Ask(past, "f", 0, 1000);
                server.TakeSending(1);
                Assert.Equal(1000L, server.TakeResult());
                (byte[] first, long sent) = Answer(past, 1000);
                Assert.Equal(1000L, sent);
                AssertSame(content.AsSpan(0, 1000).ToArray(), first);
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

        // What was still staged as each send answered: its "head\n" where nothing went out.
        public readonly BlockingCollection<int> Staged = new();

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
                    server.Staged.Add(StagedOf(conn));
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

    // Written and not sent.
    private static int StagedOf(TcpConnection conn)
        => (int)typeof(TcpConnection).GetField("WriteTail", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(conn)!;

    // As many file sends as a reactor has in flight (Reactor.MaxPipes).
    private static int MaxPipes()
        => (int?)typeof(Reactor).GetField("MaxPipes", BindingFlags.NonPublic | BindingFlags.Static)?.GetValue(null) ?? 32;

    // The process's io-wq workers waiting in a socket's send for room, a splice's into a client that doesn't read.
    private static int BlockedWorkers()
    {
        int count = 0;
        foreach (string task in Directory.EnumerateDirectories("/proc/self/task"))
        {
            try
            {
                if (File.ReadAllText(Path.Combine(task, "comm")).StartsWith("iou-wrk-", StringComparison.Ordinal)
                    && File.ReadAllText(Path.Combine(task, "wchan")) == "wait_woken")
                {
                    count++;
                }
            }
            catch (IOException)
            {
                // a worker that exited meanwhile
            }
        }
        return count;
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
