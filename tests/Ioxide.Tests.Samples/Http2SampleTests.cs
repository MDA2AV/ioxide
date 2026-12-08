using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace Ioxide.Tests;

/// <summary>The Http2 samples: h2c in pure C#, and h2 over TLS beside HTTP/1.1, by name and across a renewal.</summary>
internal static class Http2SampleTests
{
    public static void Register(Runner runner)
    {
        runner.Sample("http2/managed-buffered: answers h2c requests, several at once on one connection", () =>
        {
            int port = Sample.OnTcp("Http2/ManagedBuffered");
            using HttpClient client = H2();
            string[] bodies = Task.WhenAll(Enumerable.Range(0, 8).Select(_ => client.GetStringAsync($"http://127.0.0.1:{port}/hello"))).Result;
            Assert.True(bodies.All(b => b == "ok"), $"answered [{string.Join(", ", bodies)}]");
        });

        runner.Sample("http2/managed-streamed-request: an upload past the stream's window is read through to its end", () =>
        {
            int port = Sample.OnTcp("Http2/ManagedStreamedRequest");
            using HttpClient client = H2();
            using HttpResponseMessage response = client.PostAsync($"http://127.0.0.1:{port}/upload", new ByteArrayContent(new byte[1 << 20])).Result;
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("1048576 bytes\n", response.Content.ReadAsStringAsync().Result);
        });

        runner.Sample("http2/managed-streamed-response: a response comes a chunk at a time to its end, and an endless one ends when the client cancels it, the connection serving on", () =>
        {
            int port = Sample.OnTcp("Http2/ManagedStreamedResponse", ("PLAYGROUND_CHUNKS", "8"), ("PLAYGROUND_CHUNK_BYTES", "1024"));
            using HttpClient client = H2();
            string chunk = new string('x', 1023) + "\n";
            Assert.Equal(string.Concat(Enumerable.Repeat(chunk, 8)), client.GetStringAsync($"http://127.0.0.1:{port}/").Result);
            Assert.True(ReadThenCancel(client, $"http://127.0.0.1:{port}/feed", 64 * 1024), "the feed stopped");
            Assert.Equal(string.Concat(Enumerable.Repeat(chunk, 8)), client.GetStringAsync($"http://127.0.0.1:{port}/").Result);
        });

        runner.Sample("http2/managed-streamed-both: /echo sends back what is uploaded, and /feed streams until the client cancels it", () =>
        {
            int port = Sample.OnTcp("Http2/ManagedStreamedBoth");
            using HttpClient client = H2();
            byte[] upload = Encoding.ASCII.GetBytes(string.Concat(Enumerable.Range(0, 3000).Select(i => $"{i:D9}\n")));   // 30 KB, inside the client's window
            using HttpResponseMessage echo = client.PostAsync($"http://127.0.0.1:{port}/echo", new ByteArrayContent(upload)).Result;
            Assert.Equal(HttpStatusCode.OK, echo.StatusCode);
            Assert.True(echo.Content.ReadAsByteArrayAsync().Result.AsSpan().SequenceEqual(upload), "the echo isn't what was uploaded");
            Assert.True(ReadThenCancel(client, $"http://127.0.0.1:{port}/feed", 64 * 1024), "the feed stopped");
        });

        foreach ((string mode, bool ktls, (string, string)[] env) in Backends)
        {
            runner.Sample($"http2/tls ({mode}): a client offering h2 gets h2, and one offering http/1.1 gets HTTP/1.1, on the same port", () =>
            {
                if (ktls)
                {
                    SampleRunner.NeedsKtls("Http2/Tls");
                }
                int port = Sample.OnTcp("Http2/Tls", env);
                using HttpClient client = H2();
                using HttpResponseMessage response = client.GetAsync($"https://127.0.0.1:{port}/").Result;
                Assert.Equal(HttpVersion.Version20, response.Version);
                Assert.Equal("ok", response.Content.ReadAsStringAsync().Result);

                (_, string alpn, int status, string body) = Client.GetTlsSni(port, "/", null, ["http/1.1"], timeoutMs: 10_000);
                Assert.Equal("http/1.1", alpn);
                Assert.Equal(200, status);
                Assert.Equal("ok", body);
            });
            TlsH1.Register(runner, $"http2/tls (http/1.1, {mode})", "Http2/Tls", () => Sample.OnTcp("Http2/Tls", env), "/", TlsH1.Ok("ok"), ktls: ktls,
                kernelRx: env.Contains(("PLAYGROUND_KTLS_RX", "1")));
        }

        runner.Sample("http2/sni: each name gets its certificate and :authority its site, and a client that sends no name gets the default", () =>
        {
            int port = Sample.OnTcp("Http2/Sni");
            foreach ((string host, string subject) in new[] { ("alpha.test", "CN=alpha.test"), ("beta.test", "CN=beta.test"), ("127.0.0.1", "CN=localhost") })
            {
                X509Certificate2? served = null;
                using HttpClient client = H2(certificate => served = certificate);
                string body = client.GetStringAsync($"https://{host}:{port}/").Result;
                Assert.Equal($"site: {host}:{port}\n", body);
                Assert.True(served?.Subject == subject, $"{host} was served {served?.Subject ?? "no certificate"}, not {subject}");
            }
        });

        runner.Sample("http2/rotate: SIGHUP renews the certificate, a new connection gets the renewed one, and one from before serves on", () =>
        {
            int port = Sample.OnTcp("Http2/Rotate", ("PLAYGROUND_ROTATE_SECONDS", "0"));
            string url = $"https://alpha.test:{port}/";

            X509Certificate2? before = null;
            using HttpClient kept = H2(certificate => before = certificate);
            Assert.Equal("generation 0 (original)\n", kept.GetStringAsync(url).Result);
            Assert.Equal(Thumbprint("sni-alpha_test.crt"), before?.Thumbprint);

            Sample sample = Sample.Find("Http2/Rotate");
            sample.Signal(1);   // SIGHUP
            sample.Wrote("generation 1 (SIGHUP)");

            X509Certificate2? after = null;
            using HttpClient fresh = H2(certificate => after = certificate);
            Assert.Equal("generation 1 (renewed)\n", fresh.GetStringAsync(url).Result);
            Assert.Equal(Thumbprint("sni-alpha_test-renewed.crt"), after?.Thumbprint);
            Assert.Equal("generation 1 (renewed)\n", kept.GetStringAsync(url).Result);
        });
    }

    /// <summary>The TLS backends a sample with the kTLS knobs runs on.</summary>
    public static readonly (string Mode, bool Ktls, (string, string)[] Env)[] Backends =
    [
        ("BoringSSL", false, []),
        ("kTLS send", true, [("PLAYGROUND_KTLS_TX", "1")]),
        ("kTLS both ways", true, [("PLAYGROUND_KTLS_TX", "1"), ("PLAYGROUND_KTLS_RX", "1")]),
    ];

    /// <summary>
    /// An HttpClient that speaks h2 only, h2c over http://, connecting to 127.0.0.1 whatever the URL's host, which then
    /// goes as SNI and :authority. <paramref name="served"/> is told the server's certificate, which is accepted.
    /// </summary>
    public static HttpClient H2(Action<X509Certificate2>? served = null)
    {
        var handler = new SocketsHttpHandler
        {
            ConnectCallback = async (context, cancel) =>
            {
                var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
                await socket.ConnectAsync(IPAddress.Loopback, context.DnsEndPoint.Port, cancel);
                return new NetworkStream(socket, ownsSocket: true);
            },
            SslOptions = new SslClientAuthenticationOptions
            {
                RemoteCertificateValidationCallback = (_, certificate, _, _) =>
                {
                    if (certificate is not null)
                    {
                        served?.Invoke(new X509Certificate2(certificate));
                    }
                    return true;
                },
            },
        };
        return new HttpClient(handler)
        {
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Timeout = TimeSpan.FromSeconds(30),
        };
    }

    // Reads an endless response until enough has come, then drops it, which cancels its stream.
    private static bool ReadThenCancel(HttpClient client, string url, int enough)
    {
        using HttpResponseMessage response = client.GetAsync(url, HttpCompletionOption.ResponseHeadersRead).Result;
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        using Stream stream = response.Content.ReadAsStream();
        byte[] buffer = new byte[16 * 1024];
        int total = 0;
        while (total < enough)
        {
            int n = stream.Read(buffer);
            if (n <= 0)
            {
                return false;
            }
            total += n;
        }
        return true;
    }

    // The certificates the samples mint in the temp directory on first run.
    public static string Thumbprint(string file)
        => X509CertificateLoader.LoadCertificateFromFile(Path.Combine(Path.GetTempPath(), "ioxide-playground-quic", file)).Thumbprint;
}
