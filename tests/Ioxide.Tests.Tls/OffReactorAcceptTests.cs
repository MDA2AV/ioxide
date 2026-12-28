using System.Collections.Concurrent;
using System.Net.Sockets;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// The handshake deadline sits in a queue the reactor's ticker sweeps, so <see cref="TlsService.AcceptAsync"/>
/// is refused off the reactor thread instead of racing that sweep (#683).
/// </summary>
internal static class OffReactorAcceptTests
{
    public static void Register(Runner runner)
    {
        runner.Test("tls: AcceptAsync from another thread is refused, not left to race the deadline sweep", () =>
        {
            (string certPath, string keyPath) = TestCert.Ensure();
            var options = new TlsOptions
            {
                CertificatePath = certPath,
                KeyPath = keyPath,
                HandshakeTimeoutMs = 60_000,   // the deadline queue this protects
            };

            var outcomes = new ConcurrentQueue<string>();
            int port = TestServer.Start(OffReactorHandler(outcomes), r => TlsService.Start(r, options));

            using var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            client.GetStream().Write("not a client hello"u8);
            client.Close();

            Assert.True(SpinWait.SpinUntil(() => !outcomes.IsEmpty, 10_000), "the handler never reported an outcome");
            Assert.True(outcomes.TryDequeue(out string? outcome), "the handler's outcome was lost");
            Assert.True(outcome!.StartsWith("InvalidOperationException:", StringComparison.Ordinal),
                $"AcceptAsync off the reactor answered [{outcome}]");
            Assert.True(outcome.Contains("reactor thread", StringComparison.Ordinal),
                $"the refusal does not say where to call it: [{outcome}]");

            // The harness's readiness probe reaches the handler too; it must be refused for the same reason.
            while (outcomes.TryDequeue(out string? extra))
            {
                Assert.True(extra!.StartsWith("InvalidOperationException:", StringComparison.Ordinal),
                    $"AcceptAsync off the reactor answered [{extra}]");
            }
        });
    }

    private static Func<TcpConnection, Task> OffReactorHandler(ConcurrentQueue<string> outcomes)
        => async connection =>
        {
            await Task.Yield();   // leaves the reactor: nothing brings this continuation back

            try
            {
                using TlsSession session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
                outcomes.Enqueue("accepted");
            }
            catch (Exception e)
            {
                outcomes.Enqueue($"{e.GetType().Name}: {e.Message}");
            }
        };
}
