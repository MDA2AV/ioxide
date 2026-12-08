using System.Text;
using System.Text.RegularExpressions;

namespace Ioxide.Tests;

/// <summary>
/// The Http3 and Quic samples, driven by the harness's ngtcp2 + nghttp3 client, and the raw QUIC echo servers by the
/// Clients/Quic sample, which is their client.
/// </summary>
internal static partial class Http3SampleTests
{
    public static void Register(Runner runner)
    {
        runner.Sample("http3/managed-buffered: answers a request, and the next on the same connection", () =>
        {
            using H3TestClient client = Connect(Sample.OnQuic("Http3/ManagedBuffered"));
            Assert.Equal((200, "Hello, World!"), client.Get("/", 10_000));
            Assert.Equal((200, "Hello, World!"), client.Get("/again", 10_000));
        });

        runner.Sample("http3/managed-streamed-both: a response comes a chunk at a time, /upload counts what came, /echo sends it back, and /feed streams until the client cancels it", () =>
        {
            int port = Sample.OnQuic("Http3/ManagedStreamedBoth", ("PLAYGROUND_CHUNKS", "8"), ("PLAYGROUND_CHUNK_BYTES", "1024"));
            Streamed(port, feed: true, uploadAnswer: total => $"{total}\n");
        });

        runner.Sample("http3/nghttp3-streamed-both: a response comes a chunk at a time, /upload counts what came, and /echo sends it back", () =>
        {
            int port = Sample.OnQuic("Http3/Nghttp3StreamedBoth", ("PLAYGROUND_CHUNKS", "8"), ("PLAYGROUND_CHUNK_BYTES", "1024"));
            Streamed(port, feed: false, uploadAnswer: total => $"{total}\n");
        });

        runner.Sample("http3/nghttp3-response: a response comes a chunk at a time, and /feed streams until the client cancels it", () =>
        {
            using H3TestClient client = Connect(Sample.OnQuic("Http3/Nghttp3Response", ("PLAYGROUND_CHUNKS", "8"), ("PLAYGROUND_CHUNK_BYTES", "1024")));
            Assert.Equal((200, Chunks(8, 1024)), client.Get("/", 10_000));
            Assert.True(client.RequestThenCancel("/feed", 1_000) > 0, "the feed sent nothing");
        });

        foreach (string name in new[] { "Http3/Nghttp3Request", "Http3/Nghttp3Buffered" })
        {
            string label = name.ToLowerInvariant().Replace("http3/nghttp3", "http3/nghttp3-");
            runner.Sample($"{label}: answers h3, and HTTP/1.1 on its TCP port, and SIGTERM drains it and ends the process", () =>
            {
                int tcpPort = Sample.FreePort();
                int quicPort = Sample.OnQuic(name, ("PLAYGROUND_PORT", tcpPort.ToString()));
                Sample sample = Sample.Find(name).ListeningTcp(tcpPort);

                using (H3TestClient client = Connect(quicPort))
                {
                    Assert.Equal((200, "Hello, World!"), client.Request("POST", "/", new byte[100_000], 10_000));
                    Assert.Equal((200, "Hello, World!"), client.Get("/", 10_000));
                }
                Assert.Equal(("ok", 200), Plain(tcpPort));

                sample.Signal(15);   // SIGTERM
                Assert.Equal(0, sample.Exits(15_000));
                Assert.True(sample.Output.Contains("drain complete, exiting", StringComparison.Ordinal), "it ended without draining");
            });

            runner.Sample($"{label}: a connection that ended leaves the list SIGTERM drains, which holds only those still open", () =>
            {
                // One reactor reads every datagram in the order sent: the closes before the next connection's first.
                int tcpPort = Sample.FreePort();
                int quicPort = Sample.FreePort();
                Sample sample = Sample.Start(name, ("PLAYGROUND_PORT", tcpPort.ToString()), ("PLAYGROUND_QUIC_PORT", quicPort.ToString()),
                    ("PLAYGROUND_REACTORS", "1")).BoundUdp(quicPort, sockets: 1).ListeningTcp(tcpPort, listeners: 1);

                for (int i = 0; i < 3; i++)
                {
                    using H3TestClient ended = Connect(quicPort);
                    Assert.Equal((200, "Hello, World!"), ended.Get("/", 10_000));
                    ended.Close();
                }
                using H3TestClient open = Connect(quicPort);
                Assert.Equal((200, "Hello, World!"), open.Get("/", 10_000));

                sample.Signal(15);   // SIGTERM
                Assert.Equal(0, sample.Exits(15_000));
                Assert.True(sample.Output.Contains("draining 1 connection(s)", StringComparison.Ordinal),
                    $"SIGTERM didn't find the one connection still open: {DrainLine(sample.Output)}");
            });
        }

        runner.Sample("http3/sni: each name gets its own certificate, and a name not in the table gets the default", () =>
        {
            int port = Sample.OnQuic("Http3/Sni");
            foreach ((string host, string subject) in new[] { ("alpha.test", "CN=alpha.test"), ("beta.test", "CN=beta.test"), ("localhost", "CN=localhost") })
            {
                using H3TestClient client = Connect(port, host, recordCertificate: true);
                Assert.Equal((200, "ok\n"), client.Get("/", 10_000));
                Assert.True(client.ServerCertificateSubject().Contains(subject, StringComparison.Ordinal),
                    $"{host} was served {client.ServerCertificateSubject()}, not {subject}");
            }
        });

        runner.Sample("http3/rotate: SIGHUP renews the certificates, and a new connection is served the renewal", () =>
        {
            int port = Sample.OnQuic("Http3/Rotate", ("PLAYGROUND_ROTATE_SECONDS", "0"));
            using (H3TestClient client = Connect(port, "alpha.test"))
            {
                Assert.Equal((200, "generation 0 (original)\n"), client.Get("/", 10_000));
            }

            Sample sample = Sample.Find("Http3/Rotate");
            sample.Signal(1);   // SIGHUP
            sample.Wrote("generation 1 (SIGHUP)");

            using H3TestClient after = Connect(port, "alpha.test");
            Assert.Equal((200, "generation 1 (renewed)\n"), after.Get("/", 10_000));
        });

        runner.Sample("http3/mutual-tls: a client certificate the CA signed is named in the answer, and a client with none is anonymous", () =>
        {
            (string ca, _, _, string clientCert, string clientKey, _, _) = TestCert.EnsureMutualTls();
            int port = Sample.OnQuic("Http3/MutualTls", ("PLAYGROUND_CLIENT_CA", ca));
            using (H3TestClient alice = Connect(port, certificate: (clientCert, clientKey)))
            {
                (int status, string body) = alice.Get("/", 10_000);
                Assert.Equal(200, status);
                Assert.True(body.StartsWith("authenticated as ", StringComparison.Ordinal) && body.Contains("CN=alice", StringComparison.Ordinal),
                    $"the answer doesn't name the client: \"{body}\"");
            }
            using H3TestClient anonymous = Connect(port);
            Assert.Equal((200, "anonymous\n"), anonymous.Get("/", 10_000));
        });

        runner.Sample("http3/mutual-tls: with a certificate required, a client with none is not served, and one the CA signed is", () =>
        {
            (string ca, _, _, string clientCert, string clientKey, _, _) = TestCert.EnsureMutualTls();
            int port = Sample.OnQuic("Http3/MutualTls", ("PLAYGROUND_CLIENT_CA", ca), ("PLAYGROUND_REQUIRE_CLIENT_CERT", "1"));
            using (var anonymous = new H3TestClient("127.0.0.1", port))
            {
                anonymous.Connect();
                Assert.True(!anonymous.CompleteHandshake(5_000) || anonymous.Get("/", 5_000).Status != 200, "a client with no certificate was served");
            }
            using H3TestClient alice = Connect(port, certificate: (clientCert, clientKey));
            Assert.Equal(200, alice.Get("/", 10_000).Status);
        });

        runner.Sample("quic/alpn: h3 by ALPN is answered as HTTP/3", () =>
        {
            using H3TestClient client = Connect(Sample.OnQuic("Quic/Alpn"));
            Assert.Equal((200, "Hello, World!"), client.Get("/plaintext", 10_000));
            Assert.Equal((200, "hello /x over HTTP/3 via io_uring\n"), client.Get("/x", 10_000));
        });

        foreach (string server in new[] { "Quic/Raw", "Quic/Pipe", "Quic/Alpn" })
        {
            runner.Sample($"{server.ToLowerInvariant()}: echoes what Clients/Quic sends on its streams, round trip after round trip", () =>
            {
                int port = Sample.OnQuic(server);
                Sample client = Sample.Start("Clients/Quic",
                    ("PLAYGROUND_QUIC_PORT", port.ToString()), ("PLAYGROUND_ECHO_CONNS", "4"), ("PLAYGROUND_ECHO_SECONDS", "1"));
                Assert.Equal(0, client.Exits(60_000));
                Match trips = RoundTrips().Match(client.Output);
                Assert.True(trips.Success && long.Parse(trips.Groups[1].Value) > 0, $"no round trips: {client.Output.Trim()}");
            });
        }
    }

    private static string DrainLine(string output)
        => output.Split('\n').FirstOrDefault(line => line.Contains("SIGTERM", StringComparison.Ordinal))?.Trim() ?? "no drain line";

    [GeneratedRegex(@"\((\d+) round trips")]
    private static partial Regex RoundTrips();

    public static H3TestClient Connect(int port, string serverName = "localhost", bool recordCertificate = false,
        (string Cert, string Key)? certificate = null)
    {
        H3TestClient client = certificate is { } c
            ? new H3TestClient("127.0.0.1", port, c.Cert, c.Key) { ServerName = serverName, RecordServerCertificate = recordCertificate }
            : new H3TestClient("127.0.0.1", port) { ServerName = serverName, RecordServerCertificate = recordCertificate };
        client.Connect();
        if (!client.CompleteHandshake(10_000))
        {
            client.Dispose();
            throw new Exception($"the QUIC handshake with :{port} didn't complete");
        }
        return client;
    }

    private static string Chunks(int count, int bytes) => string.Concat(Enumerable.Repeat(new string('x', bytes - 1) + "\n", count));

    // The streamed samples' three routes, and /feed where there is one.
    private static void Streamed(int port, bool feed, Func<int, string> uploadAnswer)
    {
        using H3TestClient client = Connect(port);
        Assert.Equal((200, Chunks(8, 1024)), client.Get("/", 10_000));

        Assert.Equal((200, uploadAnswer(300_000)), client.Request("POST", "/upload", new byte[300_000], 20_000));

        byte[] upload = Encoding.ASCII.GetBytes(string.Concat(Enumerable.Range(0, 30_000).Select(i => $"{i:D9}\n")));   // 300 KB
        (int status, string echo) = client.Request("POST", "/echo", upload, 20_000);
        Assert.Equal(200, status);
        Assert.True(echo == Encoding.ASCII.GetString(upload), $"the echo isn't what was uploaded: {echo.Length} of {upload.Length} bytes");

        if (feed)
        {
            Assert.True(client.RequestThenCancel("/feed", 1_000) > 0, "the feed sent nothing");
        }
    }

    // One HTTP/1.1 request on the sample's TCP port.
    private static (string Body, int Status) Plain(int port)
    {
        using System.Net.Sockets.Socket socket = Tcp.Connect(port);
        using var stream = new System.Net.Sockets.NetworkStream(socket);
        var http = new Http1(stream);
        http.Send("/");
        Response response = http.Next();
        return (response.Text, response.Status);
    }
}
