using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using ioxide.Kestrel;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core.Features;
using Microsoft.Extensions.Logging;

namespace Ioxide.Tests;

/// <summary>The TLS features the Kestrel transport sets on a connection, read the way an app reads them, and how it ends one.</summary>
internal static class KestrelTlsTests
{
    public static void Register(Runner runner)
    {
        runner.Test("kestrel: an app reading the TLS features gets the cipher suite, protocol and ALPN its connection negotiated", () =>
        {
            (int status, string body, string negotiated) = Request(context =>
            {
                string tls = Describe(context.Features.Get<ITlsHandshakeFeature>(), context.Features.Get<ITlsApplicationProtocolFeature>());
                context.Response.ContentLength = tls.Length;
                return context.Response.WriteAsync(tls);
            });

            Assert.Equal(200, status);
            Assert.Equal(negotiated, body);
        });

        runner.Test("kestrel: the TLS features still report what the connection negotiated once Kestrel has disposed it and its TLS session", () =>
        {
            ITlsHandshakeFeature? handshake = null;
            ITlsApplicationProtocolFeature? alpn = null;

            (_, _, string negotiated) = Request(context =>
            {
                // Held past the connection, as an HTTP/2 stream's handler is when a connection error ends it first.
                handshake = context.Features.Get<ITlsHandshakeFeature>();
                alpn = context.Features.Get<ITlsApplicationProtocolFeature>();
                return Task.CompletedTask;
            });

            Assert.Equal(negotiated, Describe(handshake, alpn));
        });

        // The transport ends a TLS connection Kestrel is done with: a close_notify after the answer, then the FIN. An app's
        // abort is TCP's end, which Kestrel's own transport makes too: the FIN alone, so the client can tell it was cut.
        foreach ((bool kernelTx, string name) in new[] { (false, "BoringSSL"), (true, "kTLS send") })
        {
            bool skip = kernelTx && !Sidecars.KtlsAvailable();

            runner.Test($"kestrel ({name}): a Connection: close answer over TLS ends with a close_notify, then the FIN", () =>
            {
                (string text, bool closeNotify, int sslError, bool fin) = Ending(kernelTx, context =>
                {
                    context.Response.ContentLength = 2;
                    return context.Response.WriteAsync("ok");
                });

                Assert.True(text.StartsWith("HTTP/1.1 200") && text.EndsWith("\r\n\r\nok"), $"the answer was not whole: {text}");
                Assert.True(closeNotify, $"the answer, then the end without a close_notify (SSL error {sslError})");
                Assert.True(fin, "no FIN right after the close_notify");
            }, skip: skip);

            // Kestrel disposes the connection in the pass the app aborts it in, so the abort reaches the transport while it
            // disposes, and still cuts the connection there. What the send pump hasn't sent may go with it, as on Kestrel's
            // own transport.
            foreach (bool close in new[] { true, false })
            {
                runner.Test($"kestrel ({name}): an answer the app aborts once it has begun ends with the FIN alone, no close_notify ({(close ? "Connection: close" : "keep-alive")})", () =>
                {
                    var aborted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    (string text, bool closeNotify, _, _) = Ending(kernelTx, async context =>
                    {
                        await context.Response.WriteAsync("begun");
                        await context.Response.Body.FlushAsync();
                        context.Abort();
                        aborted.TrySetResult();
                    }, close);

                    Assert.True(aborted.Task.IsCompleted, "the app never got to abort its answer");
                    Assert.True(!closeNotify, $"a close_notify after {text.Length} bytes of an answer the app aborted: a cut answer certified whole");
                }, skip: skip);
            }
        }
    }

    // One request over TLS to a Kestrel app on the ioxide transport, Connection: close unless asked otherwise, read to the
    // end with a client that tells a close_notify from the FIN alone.
    private static (string Text, bool CloseNotify, int SslError, bool Fin) Ending(bool kernelTx, RequestDelegate handler, bool close = true)
        => WithApp(handler, port =>
        {
            using RawTlsStream tls = RawTlsStream.Connect(port, alpn: "http/1.1");
            tls.Socket.ReceiveTimeout = 10_000;
            tls.Write(close ? "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"u8 : "GET / HTTP/1.1\r\nHost: x\r\n\r\n"u8);

            var text = new StringBuilder();
            byte[] buffer = new byte[16 * 1024];
            int n;
            while ((n = tls.Read(buffer)) > 0)
            {
                text.Append(Encoding.ASCII.GetString(buffer, 0, n));
            }

            return (text.ToString(), tls.CloseNotify, tls.LastError, tls.CloseNotify && tls.FinFollows(3_000));
        }, kernelTx);

    private static string Describe(ITlsHandshakeFeature? handshake, ITlsApplicationProtocolFeature? alpn) =>
        $"{handshake?.NegotiatedCipherSuite?.ToString() ?? "null"} {handshake?.Protocol} "
        + (alpn is null ? "null" : Encoding.ASCII.GetString(alpn.ApplicationProtocol.Span));

    // One request over TLS, offering http/1.1, to a Kestrel app on the ioxide transport. Negotiated is what the
    // client's SslStream settled on, in Describe's format.
    private static (int Status, string Body, string Negotiated) Request(RequestDelegate handler) => WithApp(handler, port =>
    {
        using var client = new TcpClient();
        client.Connect(IPAddress.Loopback, port);
        client.ReceiveTimeout = 6_000;

        using var ssl = new SslStream(client.GetStream(), leaveInnerStreamOpen: false, (_, _, _, _) => true);
        ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            ApplicationProtocols = [SslApplicationProtocol.Http11],
        });

        Client.Send(ssl, "/");
        (int status, string body) = Client.ReadResponse(ssl);
        return (status, body, $"{ssl.NegotiatedCipherSuite} {ssl.SslProtocol} {ssl.NegotiatedApplicationProtocol}");
    });

    // A Kestrel app on the ioxide transport, with TLS on one reactor, for as long as the client plays its part on its port.
    private static T WithApp<T>(RequestDelegate handler, Func<int, T> client, bool kernelTx = false)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        int port = TestServer.NextPort();
        var listening = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, port));
        builder.WebHost.UseIoxide(o =>
        {
            o.ReactorCount = 1;
            o.UseTls(certPath, keyPath, [port]);
            o.Tls!.KernelTx = kernelTx;
            // Runs once the reactor has opened its listener, so the connect below is never refused.
            o.OnReactorStart = _ => listening.TrySetResult();
        });

        WebApplication app = builder.Build();
        app.Run(handler);

        app.StartAsync().GetAwaiter().GetResult();
        try
        {
            Assert.True(listening.Task.Wait(10_000), "the transport's reactor never started");
            return client(port);
        }
        finally
        {
            // Returns once Kestrel has disposed every connection, which frees each one's TLS session.
            app.StopAsync().GetAwaiter().GetResult();
            app.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
    }
}
