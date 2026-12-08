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
/// what the session wrote before and after it, also reading slowly, and a client that resets in the middle ends cleanly.
/// </summary>
/// <remarks>Over plain TCP, and what the send refuses and returns: the E2E suite's FileSendTests.</remarks>
internal static class FileSendKtlsTests
{
    private const int EPIPE = 32;

    // TcpConnection.FileSend's step while the pipe goes into the socket: a client that doesn't read holds it there.
    private const int Writing = 3;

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
        }
    }

    // Each request "<count>\n" is answered through the session with "head\n", the file's first count bytes by SendFileAsync,
    // and "tail <result>\n"; a connection the kernel doesn't make the records of is a fault.
    private sealed class FileServer
    {
        public int Port;
        public readonly BlockingCollection<TcpConnection> Sending = new();
        public readonly BlockingCollection<long> Results = new();
        public readonly ConcurrentQueue<string> Faults = new();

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

    private static FileServer Serve(bool rx, int fd, int sendBuffer = 0)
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

                var line = new StringBuilder();
                List<string> requests = Lines(line, session.DrainPlaintext());
                while (true)
                {
                    foreach (string request in requests)
                    {
                        session.Write(conn, "head\n"u8);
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
