using System.Buffers;
using System.IO.Pipelines;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TlsConnectionDualPipe.ShutdownWrite"/>: the answer arrives whole, then a close_notify, then the FIN, over
/// BoringSSL and over kTLS. Once for a small answer, and once for 8 MiB to a client that starts reading late and reads
/// slowly, so the server's send buffer is full when the close_notify goes out: the record has to wait for room, whole,
/// behind the answer, and the FIN behind it.
/// </summary>
internal static class TlsShutdownWriteTests
{
    private static readonly ServerConfig Config = new()
    {
        RecvBufferSize = 4096,
        RecvSlots = 256,
        Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = 10_000 },
    };

    private const int Large = 8 << 20;

    public static void Register(Runner runner)
    {
        bool ktls = Sidecars.KtlsAvailable();
        (string Name, bool KernelTx, bool KernelRx, bool Skip)[] modes =
        [
            ("BoringSSL", false, false, false),
            ("kTLS send", true, false, !ktls),
            ("kTLS both ways", true, true, !ktls),
        ];

        foreach ((string name, bool kernelTx, bool kernelRx, bool skip) in modes)
        {
            foreach (int answerBytes in new[] { 5, Large })
            {
                int size = answerBytes;
                bool tx = kernelTx, rx = kernelRx;
                string answer = size == Large ? "8 MiB to a client that reads late and slowly" : "a small answer";
                runner.Test($"tls shutdown write ({name}): {answer} arrives whole, then a close_notify, then the FIN", () =>
                {
                    (string certPath, string keyPath) = TestCert.Ensure();
                    var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = tx, KernelRx = rx };
                    var sessions = new TaskCompletionSource<(bool Tx, bool Rx)>(TaskCreationOptions.RunContinuationsAsynchronously);
                    (int port, _, _) = TestServer.StartConfigured(Answer(size, sessions), Config, r => TlsService.Start(r, options));

                    using RawTlsStream client = RawTlsStream.Connect(port);
                    if (size == Large)
                    {
                        Thread.Sleep(500);   // the server's send buffer fills meanwhile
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
                        if (size == Large && reads % 4 == 0)
                        {
                            Thread.Sleep(1);   // a slow reader
                        }
                    }

                    Assert.True(sessions.Task.Wait(5_000), "the handler never got its session");
                    (bool sessionTx, bool sessionRx) = sessions.Task.Result;
                    Assert.True(sessionTx == tx && sessionRx == rx, $"the session is kTLS send {sessionTx}, receive {sessionRx}, not what the test is for");
                    Assert.True(client.CloseNotify, $"{total} of {size} bytes, then {(client.BareEof ? "the end without a close_notify" : "nothing")}");
                    Assert.Equal(size, total);
                    Assert.True(client.FinFollows(3_000), "no FIN after the close_notify");
                }, skip, timeoutMs: 60_000);
            }
        }
    }

    // Writes the answer through the pipe, then ends the write side, and reads on to the client's close.
    private static Func<TcpConnection, Task> Answer(int size, TaskCompletionSource<(bool, bool)> sessions)
        => async connection =>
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

            sessions.TrySetResult((session.KernelTx, session.KernelRx));
            await using var pipe = new TlsConnectionDualPipe(connection, session);
            byte[] chunk = new byte[64 * 1024];
            for (int sent = 0; sent < size;)
            {
                int n = Math.Min(chunk.Length, size - sent);
                pipe.Output.Write(chunk.AsSpan(0, n));
                sent += n;
                if (sent % (1 << 20) == 0)
                {
                    await pipe.Output.FlushAsync();
                }
            }
            await pipe.Output.FlushAsync();

            await new ReactorSwitch(connection.RingHost);   // ShutdownWrite runs on the connection's reactor
            pipe.ShutdownWrite();

            while (true)
            {
                ReadResult read = await pipe.Input.ReadAsync();
                pipe.Input.AdvanceTo(read.Buffer.End);
                if (read.IsCompleted || read.IsCanceled)
                {
                    break;
                }
            }
        };
}
