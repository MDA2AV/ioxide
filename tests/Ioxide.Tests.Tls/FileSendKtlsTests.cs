using System.Collections.Concurrent;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using ioxide;
using ioxide.tls;
using ioxide.utils;
using Microsoft.Win32.SafeHandles;

namespace Ioxide.Tests;

/// <summary>
/// A file sent with <see cref="TcpConnection.SendFileAsync"/> where the kernel makes the records, sending and both ways: it
/// encrypts the file's pages as the splice hands them to the socket, so the client decrypts it whole and in order between
/// what the session wrote before and after it, also reading slowly; a client that resets in the middle ends cleanly, a
/// send ended while a step waits in its pipe gives that pipe to no other file, and a TLS pipe's cancel that cuts the file,
/// or comes before it, ends with the FIN alone.
/// </summary>
/// <remarks>Over plain TCP, and what the send refuses and returns: the E2E suite's FileSendTests.</remarks>
internal static class FileSendKtlsTests
{
    private const int EPIPE = 32;

    // TcpConnection.FileSend's step while the pipe goes into the socket: a client that doesn't read holds it there.
    private const int Writing = 3;

    // Its step while what was written before the file goes out.
    private const int Head = 1;

    private const int SmallSendBuffer = 16 * 1024;

    public static void Register(Runner runner, bool ktls)
    {
        foreach ((string mode, bool rx) in new[] { ("kTLS send", false), ("kTLS both ways", true) })
        {
            runner.Test($"file send ({mode}): a file larger than the slab, the pipe and the socket buffers arrives whole and in order, between what the session wrote before it and after it", () =>
            {
                byte[] content = Pattern(9 * 1024 * 1024 + 17, 1);
                using SafeFileHandle file = FileOf(content);
                FileServer server = Serve(rx, Fd(file));

                using SslStream client = Connect(server.Port);
                Ask(client, content.Length);
                (byte[] body, long result) = Answer(client, content.Length);

                Assert.Equal((long)content.Length, result);
                AssertSame(content, body);
                Assert.True(server.Faults.IsEmpty, string.Join(" | ", server.Faults));
            }, skip: !ktls);

            runner.Test($"file send ({mode}): a client that reads slowly gets the whole file", () =>
            {
                byte[] content = Pattern(3 * 1024 * 1024 + 5, 2);
                using SafeFileHandle file = FileOf(content);
                FileServer server = Serve(rx, Fd(file), SmallSendBuffer);

                using SslStream client = Connect(server.Port, receiveBuffer: 4096);
                Ask(client, content.Length);
                TcpConnection conn = server.TakeSending();
                Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Writing, 10_000), $"the send never got to the socket: step {StepOf(conn)}");

                (byte[] body, long result) = Answer(client, content.Length, chunk: 4096);
                Assert.Equal((long)content.Length, result);
                AssertSame(content, body);
                Assert.True(server.Faults.IsEmpty, string.Join(" | ", server.Faults));
            }, skip: !ktls);

            runner.Test($"file send ({mode}): a client that resets in the middle of a file ends cleanly, and the next file arrives whole", () =>
            {
                byte[] content = Pattern(4 * 1024 * 1024 + 3, 3);
                using SafeFileHandle file = FileOf(content);
                FileServer server = Serve(rx, Fd(file), SmallSendBuffer);

                var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveBufferSize = 4096 };
                TcpConnection conn;
                using (SslStream resetting = Connect(server.Port, socket))
                {
                    Ask(resetting, content.Length);
                    conn = server.TakeSending();
                    Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Writing, 10_000), "the send never got to the socket");
                    socket.LingerState = new LingerOption(true, 0);
                }

                // The caller hears of the end at once; the send is over, and its pipe given back or closed, once its splice is.
                Assert.Equal((long)-EPIPE, server.TakeResult());
                Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == 0, 10_000), "the send never ended");

                using SslStream next = Connect(server.Port);
                Ask(next, content.Length);
                server.TakeSending();
                (byte[] body, long result) = Answer(next, content.Length);
                Assert.Equal((long)content.Length, result);
                AssertSame(content, body);
                Assert.True(server.Faults.IsEmpty, string.Join(" | ", server.Faults));
            }, skip: !ktls);

            runner.Test($"file send ({mode}): a TLS pipe's cancel in the middle of a file ends it with the FIN alone, as no close_notify may certify a file cut short", () =>
            {
                byte[] content = Pattern(4 * 1024 * 1024 + 7, 4);
                using SafeFileHandle file = FileOf(content);
                FileServer server = Serve(rx, Fd(file), SmallSendBuffer);

                using RawTlsStream client = RawTlsStream.Connect(server.Port, receiveBuffer: 4096);
                client.Write(Encoding.ASCII.GetBytes($"{content.Length}\n"));
                TcpConnection conn = server.TakeSending();
                Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Writing, 10_000), "the send never got to the socket");

                // What a TLS pipe's cancel does (TlsDecryptingPipeReader.CancelPendingRead): a close_notify after what was
                // flushed, then the end, which cuts the file at the step in flight.
                typeof(TlsSession).GetMethod("CancelEnd", BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(server.TakeSession(), null);
                Assert.Equal((long)-EPIPE, server.TakeResult());

                long got = 0;
                byte[] buffer = new byte[64 * 1024];
                for (int n; (n = client.Read(buffer)) > 0;)
                {
                    got += n;
                }
                string seen = $"{(got < 5 + content.Length ? "a file cut short" : "the whole file")}, then "
                    + (client.CloseNotify ? "a close_notify" : client.BareEof ? "the FIN alone" : "?");
                Assert.True(seen == "a file cut short, then the FIN alone", $"{seen} ({got} of {5 + content.Length} bytes)");
            }, skip: !ktls);

            runner.Test($"file send ({mode}): a TLS pipe's cancel while what was written before the file still goes out sends that whole, then the FIN alone, as the file never went", () =>
            {
                byte[] content = Pattern(1024 * 1024 + 9, 5);
                byte[] head = Pattern(2 * 1024 * 1024, 6);   // more than the socket and the client hold: its flush waits for the client
                using SafeFileHandle file = FileOf(content);
                FileServer server = Serve(rx, Fd(file), SmallSendBuffer, head);

                using RawTlsStream client = RawTlsStream.Connect(server.Port, receiveBuffer: 4096);
                client.Write(Encoding.ASCII.GetBytes($"{content.Length}\n"));
                TcpConnection conn = server.TakeSending();
                Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Head, 10_000), $"the send's head never waited: step {StepOf(conn)}");

                typeof(TlsSession).GetMethod("CancelEnd", BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(server.TakeSession(), null);
                Assert.Equal((long)-EPIPE, server.TakeResult());

                long got = 0;
                byte[] buffer = new byte[64 * 1024];
                for (int n; (n = client.Read(buffer)) > 0;)
                {
                    got += n;
                }
                string seen = $"{(got == head.Length ? "the head whole" : $"{got} of the head's {head.Length} bytes")}, then "
                    + (client.CloseNotify ? "a close_notify" : client.BareEof ? "the FIN alone" : "?");
                Assert.Equal("the head whole, then the FIN alone", seen);
            }, skip: !ktls);

            runner.Test($"file send ({mode}): a file send ended while it waits on the ring for room, its pipe holding a step, closes that pipe, and the next file arrives whole", () =>
            {
                byte[] content = Pattern(1024 * 1024 + 7, 4);
                using SafeFileHandle file = FileOf(content);
                FileServer server = Serve(rx, Fd(file), SmallSendBuffer);
                server.FillNext = 1;   // the first send finds its socket full, and a send timeout on it

                var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveBufferSize = 4096 };
                TcpConnection conn;
                using (SslStream resetting = Connect(server.Port, socket))
                {
                    Ask(resetting, content.Length);
                    conn = server.TakeSending();
                    Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == Waiting && InPipeOf(conn) > 0, 10_000),
                        $"the send never waited on the ring with bytes in its pipe: step {StepOf(conn)}, {InPipeOf(conn)} bytes in the pipe");

                    // Ended first, so no splice follows the wait: under kTLS one into the reset socket can report the whole step
                    // taken, and leave the pipe empty. The client's reset then ends the wait.
                    conn.Abort();
                    Assert.True(SpinWait.SpinUntil(() => conn.IsClosed, 10_000), "the abort never ended the connection");
                    socket.LingerState = new LingerOption(true, 0);
                }

                Assert.Equal((long)-EPIPE, server.TakeResult());
                Assert.True(SpinWait.SpinUntil(() => StepOf(conn) == 0, 10_000), "the send never ended");

                using SslStream next = Connect(server.Port);
                Ask(next, content.Length);
                server.TakeSending();
                (byte[] body, long result) = Answer(next, content.Length);
                Assert.Equal((long)content.Length, result);
                AssertSame(content, body);
                Assert.True(server.Faults.IsEmpty, string.Join(" | ", server.Faults));
            }, skip: !ktls);
        }
    }

    // TcpConnection.FileSend's step while it waits on the ring for room in the socket.
    private const int Waiting = 4;

    private const int SOL_SOCKET = 1, SO_SNDTIMEO = 21, MSG_DONTWAIT = 0x40, MSG_NOSIGNAL = 0x4000;

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int setsockopt(int fd, int level, int name, long[] timeval, int length);

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern nint send(int fd, byte[] buffer, nint length, int flags);

    // A send timeout on the socket, then nonblocking sends straight to it until it takes no more: the kernel makes records
    // of those too, and a splice into the socket then gives up after the timeout and waits on the ring.
    private static void FillWithTimeout(int fd)
    {
        Assert.True(setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, [0, 20_000], 16) == 0, "SO_SNDTIMEO");
        byte[] filler = new byte[64 * 1024];
        while (send(fd, filler, filler.Length, MSG_DONTWAIT | MSG_NOSIGNAL) > 0)
        {
        }
    }

    private static int InPipeOf(TcpConnection conn)
    {
        object? send = typeof(TcpConnection).GetField("_fileSend", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(conn);
        return send is null ? 0 : (int)send.GetType().GetField("_inPipe", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(send)!;
    }

    // Each request "<count>\n" is answered through the session with "head\n", the file's first count bytes by SendFileAsync,
    // and "tail <result>\n"; a connection the kernel doesn't make the records of is a fault.
    private sealed class FileServer
    {
        public int Port;
        public readonly BlockingCollection<TcpConnection> Sending = new();
        public readonly BlockingCollection<long> Results = new();
        public readonly BlockingCollection<TlsSession> Sessions = new();
        public readonly ConcurrentQueue<string> Faults = new();

        public TlsSession TakeSession()
        {
            Assert.True(Sessions.TryTake(out TlsSession? session, 10_000), "no session");
            return session!;
        }

        // 1: the next send goes out alone behind its head, into a socket filled and given a send timeout.
        public int FillNext;

        public TcpConnection TakeSending()
        {
            Assert.True(Sending.TryTake(out TcpConnection? conn, 10_000), "the send never started");
            return conn!;
        }

        public long TakeResult()
        {
            Assert.True(Results.TryTake(out long result, 10_000), "the send never ended");
            return result;
        }
    }

    private static FileServer Serve(bool rx, int fd, int sendBuffer = 0, byte[]? head = null)
    {
        (string cert, string key) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = cert, KeyPath = key, KernelTx = true, KernelRx = rx };
        var server = new FileServer();

        server.Port = TestServer.Start(async conn =>
        {
            TlsSession session;
            try
            {
                session = await conn.Reactor.GetService<TlsService>().AcceptAsync(conn);
            }
            catch (Exception)
            {
                return;   // the harness's readiness probe, which never handshakes
            }

            try
            {
                if (!session.KernelTx || session.KernelRx != rx)
                {
                    server.Faults.Enqueue($"the kernel took kernelTx={session.KernelTx} kernelRx={session.KernelRx}");
                    return;
                }
                if (sendBuffer > 0)
                {
                    TcpSockets.SetSendBuffer(conn.ClientFd, sendBuffer);
                }
                server.Sessions.Add(session);

                var line = new StringBuilder();
                List<string> requests = Lines(line, session.DrainPlaintext());
                while (true)
                {
                    foreach (string request in requests)
                    {
                        session.Write(conn, head is null ? "head\n"u8 : head);
                        if (Interlocked.Exchange(ref server.FillNext, 0) == 1)
                        {
                            await conn.FlushAsync();
                            FillWithTimeout(conn.ClientFd);
                        }
                        ValueTask<long> send = conn.SendFileAsync(fd, 0, long.Parse(request));
                        server.Sending.Add(conn);
                        long result = await send;
                        server.Results.Add(result);
                        session.Write(conn, Encoding.ASCII.GetBytes($"tail {result}\n"));
                        await conn.FlushAsync();
                    }

                    RecvSnapshot snapshot = await conn.ReadAsync();
                    requests = [];
                    while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (item.HasBuffer)
                        {
                            requests.AddRange(Lines(line, Decrypt(session, item)));
                            conn.ReturnBuffer(in item);
                        }
                    }
                    if (snapshot.IsClosed || session.Closed)
                    {
                        return;
                    }
                }
            }
            catch (Exception e)
            {
                server.Faults.Enqueue($"{e.GetType().Name}: {e.Message}");
            }
            finally
            {
                session.Dispose();
            }
        }, r => TlsService.Start(r, options));
        return server;
    }

    private static unsafe ReadOnlySpan<byte> Decrypt(TlsSession session, in SpscRecvRing.Item item) => session.Decrypt(item.Ptr, item.Len);

    private static List<string> Lines(StringBuilder line, ReadOnlySpan<byte> bytes)
    {
        var lines = new List<string>();
        foreach (byte b in bytes)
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
        return lines;
    }

    private static SslStream Connect(int port, int receiveBuffer = 0)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        if (receiveBuffer > 0)
        {
            socket.ReceiveBufferSize = receiveBuffer;   // before the connect, so the window is small from the start
        }
        return Connect(port, socket);
    }

    private static SslStream Connect(int port, Socket socket)
    {
        socket.NoDelay = true;
        socket.Connect(IPAddress.Loopback, port);
        var client = new SslStream(new NetworkStream(socket, ownsSocket: true), leaveInnerStreamOpen: false, (_, _, _, _) => true)
        {
            ReadTimeout = 30_000,
        };
        client.AuthenticateAsClient(new SslClientAuthenticationOptions { TargetHost = "localhost" });
        return client;
    }

    private static void Ask(SslStream client, long count)
    {
        client.Write(Encoding.ASCII.GetBytes($"{count}\n"));
        client.Flush();
    }

    // "head\n", the expected bytes of the file, and the tail: those bytes, and the result the tail gives.
    private static (byte[] Body, long Result) Answer(SslStream client, int expect, int chunk = 1 << 20)
    {
        Assert.Equal("head\n", Encoding.ASCII.GetString(ReadExactly(client, 5, chunk)));
        byte[] body = ReadExactly(client, expect, chunk);

        var tail = new StringBuilder();
        while (true)
        {
            int b = client.ReadByte();
            Assert.True(b >= 0, $"the connection ended in the tail '{tail}'");
            if (b == '\n')
            {
                break;
            }
            tail.Append((char)b);
        }
        Assert.True(tail.ToString().StartsWith("tail ", StringComparison.Ordinal), $"not a tail: '{tail}'");
        return (body, long.Parse(tail.ToString(5, tail.Length - 5)));
    }

    private static byte[] ReadExactly(SslStream client, int length, int chunk)
    {
        byte[] got = new byte[length];
        for (int at = 0; at < length;)
        {
            int n = client.Read(got, at, Math.Min(chunk, length - at));
            Assert.True(n > 0, $"the connection ended after {at} of {length} bytes");
            at += n;
        }
        return got;
    }

    private static void AssertSame(byte[] expected, byte[] actual)
    {
        int at = expected.AsSpan().CommonPrefixLength(actual);
        Assert.True(at == expected.Length && at == actual.Length,
            $"{actual.Length} bytes where {expected.Length} were sent, the first difference at {at}");
    }

    private static byte[] Pattern(int length, int seed)
    {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++)
        {
            bytes[i] = (byte)(((uint)i * 2654435761u >> 24) ^ (uint)seed);
        }
        return bytes;
    }

    private static SafeFileHandle FileOf(byte[] content)
    {
        string path = Path.Combine(Path.GetTempPath(), $"ioxide-tls-file-send-{Environment.ProcessId}-{Guid.NewGuid():N}");
        File.WriteAllBytes(path, content);
        SafeFileHandle file = File.OpenHandle(path);
        File.Delete(path);
        return file;
    }

    private static int Fd(SafeFileHandle file) => (int)file.DangerousGetHandle();

    private static int StepOf(TcpConnection conn)
    {
        object? send = typeof(TcpConnection).GetField("_fileSend", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(conn);
        return send is null ? 0 : (int)send.GetType().GetField("_step", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(send)!;
    }
}
