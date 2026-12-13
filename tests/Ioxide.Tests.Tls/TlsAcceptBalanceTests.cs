using System.Buffers;
using System.IO.Pipelines;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// TLS over connections a busy reactor handed on as it accepted them (<see cref="TcpOptions.BalanceAccepts"/>): the
/// handshake is the handler's, so it runs on the reactor the socket went to, with that reactor's TLS service.
/// </summary>
internal static class TlsAcceptBalanceTests
{
    public static void Register(Runner runner, bool ktls)
    {
        foreach ((string mode, bool kernelTx, bool skip) in new[] { ("BoringSSL", false, false), ("kTLS send", true, !ktls) })
        {
            runner.Test($"tls accept balance: a connection a busy reactor hands on does its handshake, and is served, where it went ({mode})", () =>
            {
                (string certPath, string keyPath) = TestCert.Ensure();
                var services = new TlsService[2];
                var config = MoveFleet.Shared() with { Tcp = MoveFleet.Shared().Tcp! with { BalanceAccepts = true } };
                using var fleet = new MoveFleet(2, conn => Tell(services[Reactor.Current!.ShardIndex], conn), config,
                    (i, reactor) => services[i] = TlsService.Start(reactor,
                        new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx }), moves: false);
                using var busy = new BusyReactor(fleet.A);
                BusyReactor.AwaitReading(fleet.A);

                for (int i = 0; i < 100 && fleet.A.AcceptsForwarded < 5; i++)
                {
                    using var client = new SslStream(new NetworkStream(Moves.Connect(fleet.Port), ownsSocket: true), false, (_, _, _, _) => true)
                    {
                        ReadTimeout = 30_000,
                    };
                    client.AuthenticateAsClient(new SslClientAuthenticationOptions { TargetHost = "localhost" });
                    client.Write(Encoding.ASCII.GetBytes($"hello {i:D2}"));
                    var answer = new byte[9];
                    client.ReadExactly(answer);
                    Assert.Equal($"hello {i:D2}", Encoding.ASCII.GetString(answer)[1..]);
                }
                Assert.True(fleet.A.AcceptsForwarded >= 5, $"the busy reactor handed {fleet.A.AcceptsForwarded} connections on");
            }, skip);
        }
    }

    // Answers each delivery with the digit of the reactor it runs on and the delivery itself.
    private static async Task Tell(TlsService service, TcpConnection conn)
    {
        TlsSession session = await service.AcceptAsync(conn);
        await using var pipe = new TlsConnectionDualPipe(conn, session);
        while (true)
        {
            ReadResult read = await pipe.Input.ReadAsync();
            string got = Encoding.ASCII.GetString(read.Buffer.ToArray());
            pipe.Input.AdvanceTo(read.Buffer.End);
            if (read.IsCompleted)
            {
                return;
            }
            pipe.Output.Write(Encoding.ASCII.GetBytes($"{Reactor.Current!.ShardIndex}{got}"));
            await pipe.Output.FlushAsync();
        }
    }
}
