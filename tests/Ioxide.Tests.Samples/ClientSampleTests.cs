using System.Net.Sockets;

namespace Ioxide.Tests;

/// <summary>
/// The Clients and Proxy samples, each against origins that are samples too: Tcp/Raw for plaintext, Tls/OpenSsl for TLS.
/// The ones that need Postgres or Redis skip.
/// </summary>
internal static class ClientSampleTests
{
    // The playground's self-signed localhost certificate, which a TLS origin serves and a client trusts by file.
    private static string PlaygroundCa => Path.Combine(Path.GetTempPath(), "ioxide-playground-quic", "quic.crt");

    public static void Register(Runner runner)
    {
        TcpSampleTests.PlainH1(runner, "clients/http", () => Fronting("Clients/Http", Origin("Tcp/Raw")), TlsH1.Ok("ok"));

        runner.Sample("clients/http: an origin that is down is a 502, not a hang", () =>
        {
            int port = Fronting("Clients/Http", Sample.FreePort());
            Response answer = Get(port, "/");
            Assert.Equal(502, answer.Status);
            Assert.True(answer.Text.StartsWith("upstream: ", StringComparison.Ordinal), $"the 502 says \"{answer.Text}\"");
        });

        runner.Sample("clients/gateway: each path goes to its origin, a path no origin takes is a 404, and a request with no target a 400", () =>
        {
            int port = Gateway("Clients/Gateway", usersTls: false);
            Routed(port, "/users/42", "users", 5);
            Routed(port, "/orders/7", "orders", 7);
            Assert.Equal(404, Get(port, "/nobody").Status);

            using Socket socket = Tcp.Connect(port);
            using var stream = new NetworkStream(socket);
            stream.Write("NONSENSE\r\n\r\n"u8);
            Assert.Equal(400, new Http1(stream).Next().Status);
        });

        TlsH1.Register(runner, "clients/gateway-tls-pipes", "Clients/GatewayTlsPipes", () => Gateway("Clients/GatewayTlsPipes", usersTls: true), "/users/42",
            response =>
            {
                Assert.Equal(200, response.Status);
                Assert.Equal("users", response.Headers.GetValueOrDefault("x-origin"));
                Assert.Equal(8 * 1024, response.Body.Length);
            });

        runner.Sample("clients/gateway-tls-pipes: the plaintext origin answers its paths through the https front door, and a path no origin takes is a 404", () =>
        {
            int port = Gateway("Clients/GatewayTlsPipes", usersTls: true);
            using RawTlsStream client = RawTlsStream.Connect(port, alpn: "http/1.1");
            client.Socket.ReceiveTimeout = 10_000;
            var http = new Http1(client);
            http.Send("/orders/7");
            Response orders = http.Next();
            Assert.Equal((200, "orders", 7), (orders.Status, orders.Headers.GetValueOrDefault("x-origin"), orders.Body.Length));
            http.Send("/nobody");
            Assert.Equal(404, http.Next().Status);
        });

        TcpSampleTests.PlainH1(runner, "clients/https", () => Fronting("Clients/Https", Origin("Tls/OpenSsl"), ("PLAYGROUND_UPSTREAM_CA", PlaygroundCa)),
            TlsH1.Ok(8 * 1024), path: "/get");

        runner.Sample("clients/https: an origin whose certificate the client doesn't trust is a 502", () =>
        {
            int port = Fronting("Clients/Https", Origin("Tls/OpenSsl"));   // the system store, which doesn't hold the playground's certificate
            Assert.Equal(502, Get(port, "/get").Status);
        });

        RegisterFile(runner);

        TcpSampleTests.PlainH1(runner, "clients/timer", () => Sample.OnTcp("Clients/Timer"), TlsH1.Ok("20ms"), path: "/20");
        runner.Sample("clients/timer: GET /<ms> answers after that long on the ring, and with Task.Delay when the knob says so", () =>
        {
            foreach (string taskDelay in new[] { "0", "1" })
            {
                int port = Sample.OnTcp("Clients/Timer", ("PLAYGROUND_TASK_DELAY", taskDelay));
                foreach (int ms in new[] { 0, 1, 150 })
                {
                    var waited = System.Diagnostics.Stopwatch.StartNew();
                    TlsH1.Ok($"{ms}ms")(Get(port, $"/{ms}"));
                    Assert.True(waited.ElapsedMilliseconds >= ms, $"/{ms} was answered after {waited.ElapsedMilliseconds} ms");
                }
            }
        });

        runner.Sample("clients/pg", () => Sample.Skip("Clients/Pg", "needs a Postgres"));
        runner.Sample("clients/redis-stackexchange", () => Sample.Skip("Clients/RedisStackExchange", "needs a Redis"));

        TlsH1.Register(runner, "proxy/h1-to-h1", "Proxy/H1ToH1", () => Fronting("Proxy/H1ToH1", Origin("Tls/OpenSsl")), "/", TlsH1.Ok(8 * 1024), perRequest: false);

        runner.Sample("proxy/h1-to-h1: an origin that is down is a 502, and the connection serves on", () =>
        {
            int port = Fronting("Proxy/H1ToH1", Sample.FreePort());
            using RawTlsStream client = RawTlsStream.Connect(port, alpn: "http/1.1");
            client.Socket.ReceiveTimeout = 30_000;
            var http = new Http1(client);
            http.Send("/");
            Assert.Equal(502, http.Next().Status);
            http.Send("/");
            Assert.Equal(502, http.Next().Status);
        });

        runner.Sample("proxy/h2-to-h1: h2 streams, several at once, are each answered by the h1 origin", () =>
        {
            int port = Fronting("Proxy/H2ToH1", Origin("Tls/OpenSsl"));
            using HttpClient client = Http2SampleTests.H2();
            string[] bodies = Task.WhenAll(Enumerable.Range(0, 8).Select(i => client.GetStringAsync($"https://127.0.0.1:{port}/{i}"))).Result;
            Assert.True(bodies.All(b => b.Length == 8 * 1024), $"answered [{string.Join(", ", bodies.Select(b => b.Length))}] bytes");
        });

        runner.Sample("proxy/h3-to-h1: h3 requests are each answered by the h1 origin", () =>
        {
            int origin = Origin("Tls/OpenSsl");
            int port = Sample.OnQuic("Proxy/H3ToH1", ("PLAYGROUND_UPSTREAM_PORT", origin.ToString()));
            using H3TestClient client = Http3SampleTests.Connect(port);
            for (int i = 0; i < 3; i++)
            {
                (int status, string body) = client.Get($"/{i}", 20_000);
                Assert.Equal(200, status);
                Assert.Equal(8 * 1024, body.Length);
            }
        });
    }

    /// <summary>Starts a sample as an origin on a port of its own, and gives the port.</summary>
    private static int Origin(string name, params (string, string)[] env) => Sample.OnTcp(name, env);

    /// <summary>Starts a client sample in front of the origin's port, and gives its own.</summary>
    private static int Fronting(string name, int upstreamPort, params (string, string)[] env)
        => Sample.OnTcp(name, [("PLAYGROUND_UPSTREAM_PORT", upstreamPort.ToString()), .. env]);

    // The gateways' origins are literals no knob reaches: "users" on 8081, or https on 8444, and "orders" on 8082. Each
    // is a Tcp/Raw whose body length says which, or Tls/OpenSsl for https.
    private static int Gateway(string name, bool usersTls)
    {
        int users = usersTls ? 8444 : 8081;
        Sample.RequireFree(users, name);
        Sample.RequireFree(8082, name);
        if (usersTls)
        {
            Sample.Start("Tls/OpenSsl", ("PLAYGROUND_PORT", "8444")).ListeningTcp(8444);
        }
        else
        {
            Sample.Start("Tcp/Raw", ("PLAYGROUND_PORT", "8081"), ("PLAYGROUND_BODY", "5")).ListeningTcp(8081);
        }
        Sample.Start("Tcp/Raw", ("PLAYGROUND_PORT", "8082"), ("PLAYGROUND_BODY", "7")).ListeningTcp(8082);
        return Sample.OnTcp(name);
    }

    private static void Routed(int port, string path, string origin, int length)
    {
        Response response = Get(port, path);
        Assert.Equal((200, origin, length), (response.Status, response.Headers.GetValueOrDefault("x-origin"), response.Body.Length));
    }

    private static Response Get(int port, string path)
    {
        using Socket socket = Tcp.Connect(port);
        socket.ReceiveTimeout = 30_000;
        using var stream = new NetworkStream(socket);
        var http = new Http1(stream);
        http.Send(path);
        return http.Next();
    }

    // Two files, one small, one past the reader's 1 MiB buffer so the buffer path reads it in several goes, made once.
    private static readonly Lazy<string> Assets = new(() =>
    {
        string dir = Directory.CreateTempSubdirectory("ioxide-samples-files-").FullName;
        File.WriteAllText(Path.Combine(dir, "a.txt"), SmallFile);
        byte[] big = new byte[3 * 1024 * 1024 + 17];
        new Random(749).NextBytes(big);
        File.WriteAllBytes(Path.Combine(dir, "big.bin"), big);
        AppDomain.CurrentDomain.ProcessExit += (_, _) => Directory.Delete(dir, recursive: true);
        return dir;
    });

    private static readonly string SmallFile = string.Concat(Enumerable.Range(0, 500).Select(i => $"line {i:D4}\n"));

    private static void RegisterFile(Runner runner)
    {
        Action<Response> small = response =>
        {
            Assert.Equal(200, response.Status);
            Assert.Equal("text/plain", response.Headers.GetValueOrDefault("content-type"));
            Assert.Equal(SmallFile, response.Text);
        };

        foreach ((string mode, string tls, string buffered, bool ktls) in new[]
        {
            ("plaintext, slab", "none", "0", false), ("plaintext, buffer", "none", "1", false),
            ("kTLS send, slab", "ktls", "0", true), ("kTLS send, buffer", "ktls", "1", true), ("openssl, buffer", "openssl", "1", false),
        })
        {
            Func<int> start = () => Sample.OnTcp("Clients/File",
                ("PLAYGROUND_DIR", Assets.Value), ("PLAYGROUND_FILE_TLS", tls), ("PLAYGROUND_FILE_BUFFERED", buffered));

            runner.Sample($"clients/file ({mode}): serves each file whole, the one past the reader's buffer too, and a missing one is a 404", () =>
            {
                if (ktls)
                {
                    SampleRunner.NeedsKtls("Clients/File");
                }
                int port = start();
                using Stream stream = tls == "none" ? new NetworkStream(Tcp.Connect(port), ownsSocket: true) : Tls(port);
                var http = new Http1(stream);
                http.Send("/a.txt");
                small(http.Next());
                http.Send("/big.bin");
                Response big = http.Next();
                Assert.Equal(200, big.Status);
                Assert.True(big.Body.AsSpan().SequenceEqual(File.ReadAllBytes(Path.Combine(Assets.Value, "big.bin"))), "the big file came back changed");
                http.Send("/missing.txt");
                Assert.Equal(404, http.Next().Status);
            });

            if (tls != "none")
            {
                TlsH1.Register(runner, $"clients/file ({mode})", "Clients/File", start, "/a.txt", small, ktls: ktls);
            }
        }

        runner.Sample("clients/file: refuses openssl TLS without the buffer path, rather than put the file on the wire in the clear", () =>
        {
            Sample sample = Sample.Start("Clients/File", ("PLAYGROUND_PORT", Sample.FreePort().ToString()), ("PLAYGROUND_DIR", Assets.Value),
                ("PLAYGROUND_FILE_TLS", "openssl"), ("PLAYGROUND_FILE_BUFFERED", "0"));
            Assert.Equal(1, sample.Exits(30_000));
            Assert.True(sample.Output.Contains("openssl TLS has no slab path", StringComparison.Ordinal), "it exited without saying why");
        });
    }

    private static RawTlsStream Tls(int port)
    {
        RawTlsStream client = RawTlsStream.Connect(port, alpn: "http/1.1");
        client.Socket.ReceiveTimeout = 10_000;
        return client;
    }
}
