using System.Buffers;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Text;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// A client's KeyUpdate that asks for the server's (RFC 8446 4.6.3): the server's goes ahead of its next answer, and the
/// answer under the next key. BoringSSL does it alone; under kTLS send, where nothing BoringSSL makes is sent, the reactor
/// sends the KeyUpdate through the kernel and gives it the next key. The client is BoringSSL, which reads nothing sealed
/// with a key it isn't at.
/// </summary>
internal static class KeyUpdateTests
{
    // The kernel takes a second key from here on. Before, a client that asks for one loses its connection.
    private static readonly bool KernelTakesNextKey = TestServer.KernelAtLeast(6, 14);

    public static void Register(Runner runner, bool ktls)
    {
        foreach ((string mode, bool tx) in new[] { ("BoringSSL", false), ("kTLS send", true) })
        {
            bool kernelTx = tx;
            bool skip = tx && !(ktls && KernelTakesNextKey);

            foreach (LineEchoHandlers.Path path in Enum.GetValues<LineEchoHandlers.Path>())
            {
                runner.Test($"tls key update ({mode}, {path}): a client that asks for new keys gets them ahead of its next answer, every time", () =>
                {
                    using RawTlsStream client = Connect(Start(LineEchoHandlers.Create(path, new ServerLog()), kernelTx));
                    for (int i = 1; i <= 5; i++)
                    {
                        client.KeyUpdate(requested: true);
                        client.Write(Encoding.ASCII.GetBytes($"{i}\n"));
                        Assert.Equal($"ack:{i}\n", ReadLine(client));
                        Assert.Equal(i, client.ServerKeyUpdates);
                    }
                }, skip: skip);
            }

            runner.Test($"tls key update ({mode}): a client that changes its own keys without asking for the server's gets none", () =>
            {
                using RawTlsStream client = Connect(Start(LineEcho, kernelTx));
                client.KeyUpdate();
                client.Write("one\n"u8);
                Assert.Equal("ack:one\n", ReadLine(client));
                Assert.Equal(0, client.ServerKeyUpdates);
            }, skip: skip);

            runner.Test($"tls key update ({mode}): a client that asks twice before the server has anything to send gets one", () =>
            {
                using RawTlsStream client = Connect(Start(LineEcho, kernelTx));
                foreach (string part in new[] { "a", "b\n" })
                {
                    client.KeyUpdate(requested: true);
                    client.Write(Encoding.ASCII.GetBytes(part));
                }
                Assert.Equal("ack:ab\n", ReadLine(client));
                Assert.Equal(1, client.ServerKeyUpdates);
            }, skip: skip);

            runner.Test($"tls key update ({mode}): asked for with the client's Finished, ahead of its first request", () =>
            {
                using RawTlsStream client = RawTlsStream.ConnectWithFinished(Start(LineEcho, kernelTx), after: default, request: "one\n"u8, askForKeys: true);
                client.Socket.ReceiveTimeout = 10_000;
                Assert.Equal("ack:one\n", ReadLine(client));
                Assert.Equal(1, client.ServerKeyUpdates);
                client.Write("two\n"u8);
                Assert.Equal("ack:two\n", ReadLine(client));
                Assert.Equal(1, client.ServerKeyUpdates);
            }, skip: skip);

            // The handshake then fails before the kernel has a key, and what the client gets is BoringSSL's.
            runner.Test($"tls key update ({mode}): asked for with the client's Finished, ahead of a record that doesn't decrypt, which still gets its alert", () =>
            {
                using RawTlsStream client = RawTlsStream.ConnectWithFinished(Start(LineEcho, kernelTx), after: DecryptFaultTests.BadRecord(), request: "one\n"u8, askForKeys: true);
                client.Socket.ReceiveTimeout = 10_000;
                Assert.Equal("", ReadLine(client));
                Assert.Equal("SSLV3_ALERT_BAD_RECORD_MAC", client.ErrorReason ?? "no alert");
            }, skip: skip);

            // The pipe's end sends the answer and disposes the session, with our KeyUpdate still on its way ahead of it. The
            // answer is shorter than the KeyUpdate, whose completion mustn't pass for its own.
            runner.Test($"tls key update ({mode}): a short answer left to the pipe's end still arrives, then the close_notify", () =>
            {
                using RawTlsStream client = Connect(Start(Piped(async pipe =>
                {
                    ReadResult read = await pipe.Input.ReadAsync();
                    pipe.Input.AdvanceTo(read.Buffer.End);
                    pipe.Output.Write("a\n"u8);
                }), kernelTx));
                client.KeyUpdate(requested: true);
                client.Write("one\n"u8);
                Assert.Equal("a\n", ReadLine(client));
                Assert.Equal(1, client.ServerKeyUpdates);
                Assert.Equal(0, client.Read(new byte[16]));
                Assert.True(client.CloseNotify, $"the answer ended without a close_notify the client could read ({client.ErrorReason})");
            }, skip: skip);

            runner.Test($"tls key update ({mode}): a client that asks for new keys and closes gets a close_notify it can read", () =>
            {
                using RawTlsStream client = Connect(Start(LineEcho, kernelTx));
                client.KeyUpdate(requested: true);
                client.SendCloseNotify();
                Assert.Equal(0, client.Read(new byte[16]));
                Assert.True(client.CloseNotify, $"no close_notify the client could read ({client.ErrorReason})");
            }, skip: skip);

            // A server that reads while it answers, as an HTTP/2 one does: our KeyUpdates go between the flushes of an answer
            // whose client reads slower than the server writes, so they wait for room too.
            foreach ((string how, WriteOverflowStrategy overflow, int piece, bool offReactor) in new[]
            {
                ("flushed in pieces", WriteOverflowStrategy.Grow, 10_000, false),
                ("flushed from another thread", WriteOverflowStrategy.Grow, 10_000, true),
                ("spilled into segments", WriteOverflowStrategy.Segmented, 300_000, false),
            })
            {
                runner.Test($"tls key update ({mode}): asked for over and over during a large answer {how}, which arrives whole", () =>
                {
                    const int Total = 6_000_000, Asks = 20;
                    int port = Start(Piped(pipe => Download(pipe, Total, piece, offReactor)), kernelTx, overflow);
                    using RawTlsStream client = Connect(port, receiveBuffer: 32 * 1024);
                    client.Write("go"u8);

                    byte[] buffer = new byte[64 * 1024];
                    int got = 0, asked = 0;
                    while (got < Total)
                    {
                        if (asked < Asks && got >= (long)Total * asked / Asks)
                        {
                            asked++;
                            client.KeyUpdate(requested: true);
                            client.Write("x"u8);
                        }
                        ReadPattern(client, buffer, ref got);
                    }
                    Assert.True(client.ServerKeyUpdates is > 1 and <= Asks, $"{client.ServerKeyUpdates} KeyUpdates for {asked} asked for");
                }, skip: skip);
            }

            // The socket takes our KeyUpdate and a part of the flush behind it: the rest goes on from there, under the next key.
            runner.Test($"tls key update ({mode}): asked for ahead of one flush that the socket takes in parts, which arrives whole", () =>
            {
                const int Total = 6_000_000;
                using RawTlsStream client = Connect(Start(Piped(pipe => Download(pipe, Total, Total, offReactor: false)), kernelTx), receiveBuffer: 32 * 1024);
                client.KeyUpdate(requested: true);
                client.Write("go"u8);
                byte[] buffer = new byte[64 * 1024];
                for (int got = 0; got < Total;)
                {
                    ReadPattern(client, buffer, ref got);
                }
                Assert.Equal(1, client.ServerKeyUpdates);
            }, skip: skip);

            // Their key updates are cut short on the way, and the connection objects they leave serve the next clients.
            runner.Test($"tls key update ({mode}): clients that ask for new keys and vanish leave nothing to the next ones", () =>
            {
                const int Total = 6_000_000;   // more than the socket takes at once: a send cut short is where a leftover would show
                (int port, Reactor reactor) = StartOn(Piped(pipe => Download(pipe, Total, 100_000, offReactor: false)), kernelTx);
                byte[] buffer = new byte[64 * 1024];
                for (int round = 0; round < 3; round++)
                {
                    for (int i = 0; i < 20; i++)
                    {
                        using RawTlsStream client = Connect(port, receiveBuffer: 32 * 1024);
                        client.Write("go"u8);
                        int got = 0;
                        for (int ask = 0; ask < 2; ask++)
                        {
                            for (int reads = i % 7; reads > 0; reads--)
                            {
                                ReadPattern(client, buffer, ref got);
                            }
                            client.KeyUpdate(requested: true);
                            client.Write("x"u8);
                        }
                        client.Socket.LingerState = new LingerOption(i % 2 == 0, 0);   // half of them reset
                    }
                    Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 10_000), $"{Moves.LiveOn(reactor)} connections still held");

                    RawTlsStream[] next = [.. Enumerable.Range(0, 8).Select(_ => Connect(port, receiveBuffer: 32 * 1024))];
                    foreach (RawTlsStream client in next)
                    {
                        client.Write("go"u8);
                        for (int got = 0; got < Total;)
                        {
                            ReadPattern(client, buffer, ref got);
                        }
                    }
                    foreach (RawTlsStream client in next)
                    {
                        client.Dispose();
                    }
                }
            }, skip: skip);
        }

        // As before Linux 6.14, where a second key is refused with EBUSY.
        runner.Test("tls key update (kTLS send): where the kernel takes no second key, a client that asks for one loses its connection, unanswered, and no other does", () =>
        {
            using var log = new StderrCapture();
            (int port, Reactor reactor) = StartOn(LineEcho, kernelTx: true);
            using RawTlsStream asks = Connect(port), other = Connect(port);
            foreach (RawTlsStream client in new[] { asks, other })
            {
                client.Write("one\n"u8);
                Assert.Equal("ack:one\n", ReadLine(client));
            }
            Assert.True(RefuseKeys(reactor).Wait(10_000), "the reactor never took the filter");

            asks.KeyUpdate(requested: true);
            asks.Write("two\n"u8);
            Assert.Equal("", ReadLine(asks));
            Assert.True(asks.ErrorReason is null or "UNEXPECTED_EOF_WHILE_READING", $"the client was sent something it couldn't read ({asks.ErrorReason})");
            Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 1, 10_000), $"{Moves.LiveOn(reactor)} connections open, not one");
            Assert.True(log.Text.Contains("IOX-TLS-004"), $"the end was not explained: [{log.Text}]");

            other.Write("two\n"u8);
            Assert.Equal("ack:two\n", ReadLine(other));
        }, skip: !ktls || !Seccomp.Available);
    }

    // setsockopt(SOL_TLS, TLS_TX) fails with EBUSY on this reactor's thread from here on.
    private static async Task RefuseKeys(Reactor reactor)
    {
        const uint SolTls = 282, TlsTx = 1, Ebusy = 16;
        await new ReactorSwitch(reactor);
        Seccomp.Refuse(x64: 54, arm64: 208, Ebusy, (1, SolTls), (2, TlsTx));
    }

    private static readonly Func<TcpConnection, Task> LineEcho = LineEchoHandlers.Create(LineEchoHandlers.Path.Pipe, new ServerLog());

    private static Func<TcpConnection, Task> Piped(Func<TlsConnectionDualPipe, Task> serve) => async connection =>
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
        await serve(pipe);
    };

    // Answers the client's first bytes with `total` bytes of the pattern, a flush for each `piece`, and reads on meanwhile.
    private static async Task Download(TlsConnectionDualPipe pipe, int total, int piece, bool offReactor)
    {
        ReadResult first = await pipe.Input.ReadAsync();
        pipe.Input.AdvanceTo(first.Buffer.End);
        _ = ReadOn(pipe.Input);

        for (int sent = 0; sent < total;)
        {
            for (int end = Math.Min(sent + piece, total); sent < end;)
            {
                int n = Math.Min(4096, end - sent);
                Fill(pipe.Output.GetSpan(n)[..n], sent);
                pipe.Output.Advance(n);
                sent += n;
            }

            if (offReactor)
            {
                await Task.Yield();   // no context to come back to: on to the pool
            }
            if ((await pipe.Output.FlushAsync()).IsCompleted)
            {
                return;   // the client has gone
            }
        }
    }

    private static async Task ReadOn(PipeReader input)
    {
        try
        {
            while (true)
            {
                ReadResult read = await input.ReadAsync();
                input.AdvanceTo(read.Buffer.End);
                if (read.IsCompleted)
                {
                    return;
                }
            }
        }
        catch (Exception e) when (e is IOException or InvalidOperationException)
        {
            // Reset by the client, or the pipe was disposed under the read.
        }
    }

    // One read of a download, checked; `got` counts its bytes.
    private static void ReadPattern(RawTlsStream client, byte[] buffer, ref int got)
    {
        int n = client.Read(buffer);
        Assert.True(n > 0, $"the answer ended after {got} bytes and {client.ServerKeyUpdates} KeyUpdates ({client.ErrorReason})");
        for (int i = 0; i < n; i++, got++)
        {
            if (buffer[i] != Pattern(got))
            {
                Assert.True(false, $"byte {got} of the answer arrived altered");
            }
        }
    }

    private static void Fill(Span<byte> into, int from)
    {
        for (int i = 0; i < into.Length; i++)
        {
            into[i] = Pattern(from + i);
        }
    }

    private static byte Pattern(int at) => (byte)(at * 31 + (at >> 8));

    private static int Start(Func<TcpConnection, Task> handler, bool kernelTx, WriteOverflowStrategy overflow = WriteOverflowStrategy.Grow)
        => StartOn(handler, kernelTx, overflow).Port;

    private static (int Port, Reactor Reactor) StartOn(Func<TcpConnection, Task> handler, bool kernelTx, WriteOverflowStrategy overflow = WriteOverflowStrategy.Grow)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx };
        var config = new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64, WriteOverflow = overflow },
        };
        (int port, Reactor reactor, _) = TestServer.StartConfigured(handler, config, r => TlsService.Start(r, options));
        return (port, reactor);
    }

    private static RawTlsStream Connect(int port, int receiveBuffer = 0)
    {
        RawTlsStream client = RawTlsStream.Connect(port, receiveBuffer: receiveBuffer);
        client.Socket.ReceiveTimeout = 10_000;
        return client;
    }

    // Up to the end of the line, or of the connection.
    private static string ReadLine(RawTlsStream client)
    {
        var line = new StringBuilder();
        byte[] one = new byte[1];
        while (line.Length == 0 || line[^1] != '\n')
        {
            if (client.Read(one) <= 0)
            {
                break;
            }
            line.Append((char)one[0]);
        }
        return line.ToString();
    }
}
