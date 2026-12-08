using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using ioxide;
using ioxide.tls;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// The receive queue's pause (TcpOptions.RecvQueuePauseAt) under TLS: with BoringSSL, whose records wait in the queue until
/// the handler reads its pipe, and under kTLS receive, where the recv brings the kernel's plaintext: a record a message,
/// each its own completion until the pause. And the client's close_notify, at which the kernel stops a recv with EIO,
/// ending a recv whose cancel for the pause is out.
/// </summary>
internal static class KtlsRecvPauseTests
{
    private const int PauseNone = 0, PauseDown = 2;
    private const int Message = 16;
    private static readonly int PauseAt = new TcpOptions().RecvQueuePauseAt;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recvPause")]
    private static extern ref int PauseOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_recv")]
    private static extern ref SpscRecvRing QueueOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_Count")]
    private static extern int CountOf(SpscRecvRing queue);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_InputEnded")]
    private static extern bool InputEndedOf(TcpConnection conn);

    public static void Register(Runner runner, bool ktls)
    {
        // BoringSSL decrypts as its pipe is read, so records wait in the receive queue while the handler doesn't read.
        runner.Test("tls: a handler that stops reading its TLS pipe while its client sends small records pauses its connection's recv, and reads every byte in order once it reads", () =>
        {
            int sent = 2 * PauseAt + 16;
            var gate = new TaskCompletionSource();
            (Reactor reactor, RawTlsStream client, TcpConnection conn) = ConnectBoringSsl(gate.Task, sent * Message);
            using (client)
            {
                long at = SendQueued(client, conn, PauseAt, 0);
                AwaitPause(conn, PauseDown);
                for (int i = 0; i < sent - PauseAt; i++)
                {
                    at = SendMessage(client, at);
                }

                Moves.On(reactor, () => gate.SetResult());
                Assert.Equal($"{sent * Message} in order\n", ReadLine(client));
                Assert.True(!conn.RecvOverflowed, "the queue overflowed");
            }
        });

        runner.Test("ktls rx: a handler that stops reading while its client sends small records pauses its connection's recv, and gets every byte in order once it reads", () =>
        {
            int sent = PauseAt + 16;
            var gate = new TaskCompletionSource();
            (Reactor reactor, RawTlsStream client, TcpConnection conn) = Connect(gate.Task, sent * Message);
            using (client)
            {
                long at = SendQueued(client, conn, PauseAt, 0);
                AwaitPause(conn, PauseDown);
                for (int i = 0; i < sent - PauseAt; i++)
                {
                    at = SendMessage(client, at);
                }

                Moves.On(reactor, () => gate.SetResult());
                Assert.Equal($"{sent * Message} in order\n", ReadLine(client));
            }
        }, skip: !ktls);

        // The message that takes the queue to the pause and the close_notify behind it come in one batch: the recv's completion,
        // whose pause sends its cancel, then its EIO, which ends it first. The close_notify ends the client's input, so the
        // recv is armed again all the same, to read the FIN.
        runner.Test("ktls rx: a client's close_notify that ends a recv whose cancel for the pause is out leaves no pause: the recv reads on to the FIN", () =>
        {
            var gate = new TaskCompletionSource();
            (Reactor reactor, RawTlsStream client, TcpConnection conn) = Connect(gate.Task, total: 0);
            using (client)
            {
                long at = SendQueued(client, conn, PauseAt - 1, 0);
                using (Moves.Hold(reactor))
                {
                    SendMessage(client, at);
                    client.SendRecord(21, [1, 0]);   // close_notify
                    Assert.True(SpinWait.SpinUntil(() => Unread(conn) == 38 + 24, 5_000), $"{Unread(conn)} bytes wait in the kernel, not the two records'");
                }
                Assert.True(SpinWait.SpinUntil(() => InputEndedOf(conn) && Pause(conn) == PauseNone, 5_000),
                    $"input ended {InputEndedOf(conn)}, the pause at {Pause(conn)}");

                Moves.On(reactor, () => gate.SetResult());
                Assert.Equal($"{PauseAt * Message} in order, then the end of its input\n", ReadLine(client));
            }
            Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 10_000), "the client closed and its connection is still held");
        }, skip: !ktls);
    }

    // A kTLS server both ways whose handler says "ready" once its handshake and the receive handoff are done, waits for the
    // gate, reads the stream through the raw API to `total` bytes, or to the end of its input with none, and answers.
    private static (Reactor Reactor, RawTlsStream Client, TcpConnection Conn) Connect(Task gate, long total)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = true, KernelRx = true };
        var accepted = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        (int port, Reactor reactor, _) = TestServer.StartConfigured(async conn =>
        {
            TlsSession session;
            try
            {
                session = await conn.Reactor.GetService<TlsService>()!.AcceptAsync(conn);
            }
            catch (IOException)
            {
                return;   // the harness probes the port with a raw TCP connection, which fails the handshake
            }

            try
            {
                session.Write(conn, Encoding.ASCII.GetBytes(session.KernelRx ? "ready\n" : "no kTLS receive\n"));
                await conn.FlushAsync();
                accepted.TrySetResult(conn);
                await gate;

                long received = 0;
                bool inOrder = true, ended = false;
                while (inOrder && !ended && (total == 0 || received < total))
                {
                    RecvSnapshot snapshot = await conn.ReadAsync();
                    while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (!item.HasBuffer)
                        {
                            continue;
                        }
                        ReadOnlySpan<byte> bytes = item.AsSpan();
                        for (int i = 0; i < bytes.Length && inOrder; i++, received++)
                        {
                            inOrder = bytes[i] == StreamByte(received);
                        }
                        conn.ReturnBuffer(in item);
                    }
                    ended = snapshot.IsClosed;
                }

                string answer = !inOrder ? $"out of order at {received - 1}\n"
                    : ended ? $"{received} in order, then the end of its input\n" : $"{received} in order\n";
                session.Write(conn, Encoding.ASCII.GetBytes(answer));
                await conn.FlushAsync();
            }
            finally
            {
                session.ShutdownWrite();
                session.Dispose();
            }
        }, new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 8 },
        }, r => TlsService.Start(r, options));

        RawTlsStream client = RawTlsStream.Connect(port, ownRecords: true);
        client.Socket.ReceiveTimeout = 10_000;
        Assert.Equal("ready\n", ReadLine(client));
        Assert.True(accepted.Task.Wait(10_000), "the handler never got past its handshake");
        return (reactor, client, accepted.Task.Result);
    }

    // A server whose handler reads its TLS pipe, decrypted by BoringSSL: "ready" once its handshake is done, then nothing until
    // the gate opens, then the stream to `total` bytes, and its answer.
    private static (Reactor Reactor, RawTlsStream Client, TcpConnection Conn) ConnectBoringSsl(Task gate, long total)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath };
        var accepted = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        (int port, Reactor reactor, _) = TestServer.StartConfigured(async conn =>
        {
            TlsSession session;
            try
            {
                session = await conn.Reactor.GetService<TlsService>()!.AcceptAsync(conn);
            }
            catch (IOException)
            {
                return;   // the harness probes the port with a raw TCP connection, which fails the handshake
            }

            var pipe = new TlsConnectionDualPipe(conn, session);
            try
            {
                await pipe.Output.WriteAsync(Encoding.ASCII.GetBytes("ready\n"));
                accepted.TrySetResult(conn);
                await gate;

                long received = 0;
                bool inOrder = true;
                while (inOrder && received < total)
                {
                    System.IO.Pipelines.ReadResult read = await pipe.Input.ReadAsync();
                    foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                    {
                        foreach (byte b in segment.Span)
                        {
                            inOrder &= b == StreamByte(received++);
                        }
                    }
                    pipe.Input.AdvanceTo(read.Buffer.End);
                    if (read.IsCompleted)
                    {
                        break;
                    }
                }
                await pipe.Output.WriteAsync(Encoding.ASCII.GetBytes(inOrder ? $"{received} in order\n" : "out of order\n"));
            }
            finally
            {
                await pipe.DisposeAsync();
            }
        }, new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 8 },
        }, r => TlsService.Start(r, options));

        RawTlsStream client = RawTlsStream.Connect(port, ownRecords: true);
        client.Socket.ReceiveTimeout = 10_000;
        Assert.Equal("ready\n", ReadLine(client));
        Assert.True(accepted.Task.Wait(10_000), "the handler never got past its handshake");
        return (reactor, client, accepted.Task.Result);
    }

    private static byte StreamByte(long at) => (byte)(at % 251);

    // The stream's next message, as a record of its own.
    private static long SendMessage(RawTlsStream client, long at)
    {
        var message = new byte[Message];
        for (int b = 0; b < message.Length; b++)
        {
            message[b] = StreamByte(at + b);
        }
        client.SendRecord(23, message);
        return at + Message;
    }

    // Each its own completion: the next is sent once the server has queued the last.
    private static long SendQueued(RawTlsStream client, TcpConnection conn, int messages, long at)
    {
        for (int i = 0; i < messages; i++)
        {
            int queued = CountOf(QueueOf(conn));
            at = SendMessage(client, at);
            Assert.True(SpinWait.SpinUntil(() => CountOf(QueueOf(conn)) == queued + 1, 5_000),
                $"the record that ends at byte {at} was never queued: {CountOf(QueueOf(conn))} queued, the pause at {Pause(conn)}");
        }
        return at;
    }

    private static int Pause(TcpConnection conn) => Volatile.Read(ref PauseOf(conn));

    private static void AwaitPause(TcpConnection conn, int state)
        => Assert.True(SpinWait.SpinUntil(() => Pause(conn) == state, 5_000),
            $"the pause never got to {state}: it is at {Pause(conn)}, {CountOf(QueueOf(conn))} queued");

    private static string ReadLine(RawTlsStream client)
    {
        var line = new StringBuilder();
        var one = new byte[1];
        while (!line.ToString().EndsWith('\n'))
        {
            if (client.Read(one) <= 0)
            {
                return $"the stream ended: {line}";
            }
            line.Append((char)one[0]);
        }
        return line.ToString();
    }

    private const ulong Fionread = 0x541B;

    [DllImport("libc", SetLastError = true)]
    private static extern int ioctl(int fd, ulong request, out int value);

    // Bytes received on the socket that nothing has read yet: under kTLS receive, the records'.
    private static int Unread(TcpConnection conn) => ioctl(conn.ClientFd, Fionread, out int waiting) == 0 ? waiting : -1;
}
