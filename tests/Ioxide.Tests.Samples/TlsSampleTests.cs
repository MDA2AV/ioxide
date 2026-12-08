using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;

namespace Ioxide.Tests;

/// <summary>The Tls samples: HTTP/1.1 over TLS by BoringSSL or the kernel, on the raw session or a pipe.</summary>
internal static class TlsSampleTests
{
    public static void Register(Runner runner)
    {
        TlsH1.Register(runner, "tls/openssl", "Tls/OpenSsl", () => Sample.OnTcp("Tls/OpenSsl"), "/", TlsH1.Ok(8 * 1024));
        TlsH1.Register(runner, "tls/ktls-tx", "Tls/KtlsTx", () => Sample.OnTcp("Tls/KtlsTx"), "/", TlsH1.Ok(8 * 1024), ktls: true);
        TlsH1.Register(runner, "tls/ktls", "Tls/Ktls", () => Sample.OnTcp("Tls/Ktls"), "/", TlsH1.Ok(8 * 1024), ktls: true, kernelRx: true);
        TlsH1.Register(runner, "tls/sni", "Tls/Sni", () => Sample.OnTcp("Tls/Sni"), "/", TlsH1.Ok(8 * 1024));
        TlsH1.Register(runner, "tls/openssl-pipes", "Tls/OpenSslPipes", () => Sample.OnTcp("Tls/OpenSslPipes"), "/", TlsH1.Ok(8 * 1024));
        TlsH1.Register(runner, "tls/ktls-pipes", "Tls/KtlsPipes", () => Sample.OnTcp("Tls/KtlsPipes"), "/", TlsH1.Ok(8 * 1024), ktls: true, kernelRx: true);
        TlsH1.Register(runner, "tls/multiport (tls door)", "Tls/MultiPort", MultiPortTls, "/", TlsH1.Ok("multiport-ok\n"));

        TlsH1.Register(runner, "tls/mtls-openssl-pipes (no client certificate)", "Tls/MtlsOpenSslPipes", () => Sample.OnTcp("Tls/MtlsOpenSslPipes", ClientCa), "/", Forbidden);
        TlsH1.Register(runner, "tls/mtls-ktls-pipes (no client certificate)", "Tls/MtlsKtlsPipes", () => Sample.OnTcp("Tls/MtlsKtlsPipes", ClientCa), "/", Forbidden, ktls: true);

        RegisterSni(runner);
        RegisterMultiPort(runner);
        RegisterMutualTls(runner, "tls/mtls-openssl-pipes", "Tls/MtlsOpenSslPipes", ktls: false);
        RegisterMutualTls(runner, "tls/mtls-ktls-pipes", "Tls/MtlsKtlsPipes", ktls: true);
    }

    private static void RegisterSni(Runner runner)
    {
        runner.Sample("tls/sni: a request is answered once: the handler takes what it reads, so its next read waits for more", () =>
        {
            using RawTlsStream client = RawTlsStream.Connect(Sample.OnTcp("Tls/Sni"), alpn: "http/1.1");
            client.Socket.ReceiveTimeout = 10_000;
            var http = new Http1(client);

            http.Send("/");
            TlsH1.Ok(8 * 1024)(http.Next());
            client.SendCloseNotify();

            TlsEnd end = TlsEnd.Of(client, http);
            Assert.True(end.Extra == 0, $"{end.Extra} more bytes came for one request: it was answered again on every read");
            end.IsClean();
        });

        runner.Sample("tls/sni: each name in the table gets its own certificate, and a client that sends no name, or one not in the table, gets the default", () =>
        {
            int port = Sample.OnTcp("Tls/Sni");
            foreach ((string? host, string subject) in new[]
            {
                ("alpha.test", "CN=alpha.test"), ("beta.test", "CN=beta.test"), (null, "CN=localhost"), ("gamma.test", "CN=localhost"),
            })
            {
                (string served, _, int status, string body) = Client.GetTlsSni(port, "/", host, ["http/1.1"], timeoutMs: 10_000);
                Assert.True(served == subject, $"asked for {host ?? "no name"}, got {served}, not {subject}");
                Assert.Equal(200, status);
                Assert.Equal(8 * 1024, body.Length);
            }
        });
    }

    private const int MultiPortTlsPort = 8081;   // a literal in the sample

    private static int MultiPortTls()
    {
        Sample.RequireFree(MultiPortTlsPort, "Tls/MultiPort");
        int port = Sample.FreePort();
        Sample.Start("Tls/MultiPort", ("PLAYGROUND_PORT", port.ToString())).ListeningTcp(port).ListeningTcp(MultiPortTlsPort);
        return MultiPortTlsPort;
    }

    private static void RegisterMultiPort(Runner runner)
    {
        runner.Sample("tls/multiport (plaintext door): answers each request, two in one segment too, and the client's FIN ends the connection with the server's FIN", () =>
        {
            Sample.RequireFree(MultiPortTlsPort, "Tls/MultiPort");
            int port = Sample.FreePort();
            Sample.Start("Tls/MultiPort", ("PLAYGROUND_PORT", port.ToString())).ListeningTcp(port).ListeningTcp(MultiPortTlsPort);

            using Socket socket = Tcp.Connect(port);
            using var stream = new NetworkStream(socket);
            var http = new Http1(stream);
            http.Send("/");
            TlsH1.Ok("multiport-ok\n")(http.Next());
            stream.Write([.. Http1.Request("/"), .. Http1.Request("/")]);
            TlsH1.Ok("multiport-ok\n")(http.Next());
            TlsH1.Ok("multiport-ok\n")(http.Next());

            socket.Shutdown(SocketShutdown.Send);
            (int extra, bool fin) = Tcp.End(http);
            Assert.True(extra == 0, $"{extra} bytes came after the answers");
            Assert.True(fin, "the server reset the connection rather than end it with its FIN");
        });
    }

    private static (string, string) ClientCa => ("PLAYGROUND_CLIENT_CA", TestCert.EnsureMutualTls().CaPath);

    private static readonly Action<Response> Forbidden = response =>
    {
        Assert.Equal(403, response.Status);
        Assert.Equal("client certificate required", response.Text);
    };

    private static void RegisterMutualTls(Runner runner, string label, string name, bool ktls)
    {
        runner.Sample($"{label}: a client certificate the CA signed is let in and named in the answer; a client with none gets the 403", () =>
        {
            if (ktls)
            {
                SampleRunner.NeedsKtls(name);
            }
            (string ca, _, _, string clientCert, string clientKey, _, _) = TestCert.EnsureMutualTls();
            int port = Sample.OnTcp(name, ("PLAYGROUND_CLIENT_CA", ca));

            Response alice = GetWithCertificate(port, clientCert, clientKey);
            Assert.Equal(200, alice.Status);
            Assert.True(alice.Headers.GetValueOrDefault("x-client")?.Contains("CN=alice", StringComparison.Ordinal) == true,
                $"the answer doesn't name the client: x-client \"{alice.Headers.GetValueOrDefault("x-client")}\"");
            Forbidden(GetWithCertificate(port, null, null));
        });

        runner.Sample($"{label}: with a certificate required, a client with none and a client whose certificate another CA signed are refused, and one the CA signed is served", () =>
        {
            if (ktls)
            {
                SampleRunner.NeedsKtls(name);
            }
            (string ca, _, _, string clientCert, string clientKey, string rogueCert, string rogueKey) = TestCert.EnsureMutualTls();
            int port = Sample.OnTcp(name, ("PLAYGROUND_CLIENT_CA", ca), ("PLAYGROUND_REQUIRE_CLIENT_CERT", "1"));

            // Under TLS 1.3 the refusal comes after the server's Finished, as an alert or as the end of the connection.
            foreach ((string who, string? cert, string? key) in new[] { ("none", null, null), ("another CA's", rogueCert, rogueKey) })
            {
                Client.TlsOutcome outcome = Client.TryGetTls(port, "/", cert, key, timeoutMs: 10_000);
                Assert.True(outcome is Client.TlsOutcome.Refused or Client.TlsOutcome.Dropped, $"a client with {who} certificate was {outcome}");
            }
            Assert.Equal(Client.TlsOutcome.Served, Client.TryGetTls(port, "/", clientCert, clientKey, timeoutMs: 10_000));
        });
    }

    // One request over SslStream, presenting the certificate when there is one.
    private static Response GetWithCertificate(int port, string? certPath, string? keyPath)
    {
        using Socket socket = Tcp.Connect(port);
        var certificates = new X509CertificateCollection();
        if (certPath is not null && keyPath is not null)
        {
            using X509Certificate2 pem = X509Certificate2.CreateFromPemFile(certPath, keyPath);
            certificates.Add(X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pfx), null));   // SslStream on Linux wants the key this way
        }

        using var ssl = new SslStream(new NetworkStream(socket, ownsSocket: false), leaveInnerStreamOpen: false, (_, _, _, _) => true);
        ssl.AuthenticateAsClient(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            EnabledSslProtocols = SslProtocols.Tls13,
            ClientCertificates = certificates,
        });

        var http = new Http1(ssl);
        http.Send("/");
        return http.Next();
    }
}
