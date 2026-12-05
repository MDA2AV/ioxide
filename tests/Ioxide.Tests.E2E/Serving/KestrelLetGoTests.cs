using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using ioxide.Kestrel;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace Ioxide.Tests;

/// <summary>
/// An ASP.NET app on the transport, whose connections its adapter lets go whenever Kestrel is done with them: after a
/// Connection: close answer, a request it refused, or a handshake that failed. Its clients can carry on regardless: the
/// adapter waits at a gate once Kestrel is done, so what they send meanwhile is held when it lets go.
/// </summary>
internal static class KestrelLetGoTests
{
    private static ReadOnlySpan<byte> CloseRequest => "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"u8;

    public static void Register(Runner runner)
    {
        bool noIncremental = !TestServer.KernelAtLeast(6, 12);

        foreach ((LetGoDriver.Mode mode, LetGoDriver.Ending ending, string name) in LetGoDriver.Cases())
        {
            bool skip = noIncremental && mode == LetGoDriver.Incremental;

            runner.Test($"kestrel let-go, a Connection: close answer: {name}", () =>
            {
                Run(tls: false, mode, ending, port => LetGoDriver.Start(port, CloseRequest));
            }, skip: skip);

            runner.Test($"kestrel let-go, a request it refused: {name}", () =>
            {
                Run(tls: false, mode, ending, port => LetGoDriver.Start(port, "NOT A REQUEST\r\n\r\n"u8));
            }, skip: skip);

            runner.Test($"kestrel let-go, a Connection: close answer over TLS: {name}", () =>
            {
                Run(tls: true, mode, ending, AnsweredOverTls);
            }, skip: skip);

            runner.Test($"kestrel let-go, a failed TLS handshake: {name}", () =>
            {
                Run(tls: true, mode, ending, port => LetGoDriver.Start(port, CloseRequest));
            }, skip: skip);
        }
    }

    private static void Run(bool tls, LetGoDriver.Mode mode, LetGoDriver.Ending ending, Func<int, Socket> letGoClient)
    {
        if (tls)
        {
            WarmTlsClient();
        }

        int port = TestServer.NextPort();
        var listening = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new LetGoDriver.Gate();

        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, port));
        builder.WebHost.UseIoxide(o =>
        {
            o.ReactorCount = 1;
            o.ConfigureServer = config => LetGoDriver.Configure(mode, ending, config);
            o.OnReactorStart = reactor =>
            {
                reactor.TcpHandle = gate.Wrap(reactor.TcpHandle);   // before the first accept is handed out
                listening.TrySetResult();
            };
            if (tls)
            {
                (string certPath, string keyPath) = TestCert.Ensure();
                o.UseTls(certPath, keyPath, [port]);
            }
        });

        WebApplication app = builder.Build();
        app.Run(context =>
        {
            context.Response.ContentLength = 2;
            return context.Response.WriteAsync("ok");
        });

        app.StartAsync().GetAwaiter().GetResult();
        try
        {
            Assert.True(listening.Task.Wait(5_000), "the reactor never came up");

            LetGoDriver.Check(() => letGoClient(port), () => LetGoDriver.Answers(() =>
                (tls ? Client.GetTls(port, "/", LetGoDriver.GraceMs) : Client.Get(port, "/", LetGoDriver.GraceMs)).Status == 200), mode, ending, gate);
        }
        finally
        {
            using var stopping = new CancellationTokenSource(3_000);
            app.StopAsync(stopping.Token).GetAwaiter().GetResult();
        }
    }

    // The .NET client's first TLS handshake in a process is slow to start: ~400 ms in a VM, longer than the 300 ms read
    // clock of the endings that set one, which then ends the connection while the server waits on the client's Finished.
    // One handshake with an SslStream of this process takes that first-time cost out of the cases. Best effort: one that
    // fails leaves the cases to run cold, and the next case tries again.
    private static bool s_tlsClientWarm;

    private static void WarmTlsClient()
    {
        if (s_tlsClientWarm)
        {
            return;
        }

        var listener = new TcpListener(IPAddress.Loopback, 0);
        try
        {
            (string certPath, string keyPath) = TestCert.Ensure();
            using X509Certificate2 certificate = X509Certificate2.CreateFromPemFile(certPath, keyPath);
            listener.Start();
            Task server = Task.Run(() =>
            {
                using TcpClient accepted = listener.AcceptTcpClient();
                using var ssl = new SslStream(accepted.GetStream());
                ssl.AuthenticateAsServer(certificate);
            });

            using (var client = new TcpClient())
            {
                client.Connect(IPAddress.Loopback, ((IPEndPoint)listener.LocalEndpoint).Port);
                using var ssl = new SslStream(client.GetStream(), leaveInnerStreamOpen: false, (_, _, _, _) => true);
                ssl.AuthenticateAsClient("localhost");
            }

            s_tlsClientWarm = server.Wait(5_000);
        }
        catch (Exception)
        {
            // cold, then: the next case tries again
        }
        finally
        {
            listener.Stop();
        }
    }

    // The request sent, the answer left unread: the driver reads it with the let-go's FIN, once the gate opens.
    private static Socket AnsweredOverTls(int port)
    {
        Socket client = LetGoDriver.Connect(port);
        using (var ssl = new SslStream(new NetworkStream(client), leaveInnerStreamOpen: true, (_, _, _, _) => true))
        {
            ssl.AuthenticateAsClient("localhost");
            ssl.Write(CloseRequest);
        }

        return client;
    }
}
