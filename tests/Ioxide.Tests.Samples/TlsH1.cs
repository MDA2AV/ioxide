using System.Text;

namespace Ioxide.Tests;

/// <summary>
/// The checks every sample serving HTTP/1.1 over TLS gets: its answers, and how a connection to it ends. A clean end is
/// the server's close_notify, then its FIN, and only that tells the client every answer came whole; a connection that
/// fails ends with the FIN alone.
/// </summary>
internal static class TlsH1
{
    /// <param name="label">The test names' prefix.</param>
    /// <param name="sample">The sample under test.</param>
    /// <param name="start">Starts the sample, and what it needs, and gives the port it serves TLS on.</param>
    /// <param name="check">What the answer to GET <paramref name="path"/> has to be.</param>
    /// <param name="perRequest">The sample frames requests, so two in one record draw two answers.</param>
    /// <param name="ktls">The sample asks for kernel TLS, which needs the tls module.</param>
    /// <param name="kernelRx">The sample asks for kernel TLS receive too, which ends a connection on the client's alert itself.</param>
    public static void Register(Runner runner, string label, string sample, Func<int> start, string path, Action<Response> check,
        bool perRequest = true, bool ktls = false, bool kernelRx = false)
    {
        string what = perRequest ? "each request, two in one record and one cut across two records too," : "a request, and the next,";
        runner.Sample($"{label}: answers {what} and the client's close_notify ends the connection with the server's close_notify, then its FIN", () =>
        {
            using RawTlsStream client = Connect(sample, start, ktls);
            var http = new Http1(client);

            http.Send(path);
            check(http.Next());
            if (perRequest)
            {
                client.Write([.. Http1.Request(path), .. Http1.Request(path)]);
                check(http.Next());
                check(http.Next());

                byte[] request = Http1.Request(path);
                client.Write(request.AsSpan(0, request.Length - 2));
                client.Write(request.AsSpan(request.Length - 2));
            }
            else
            {
                http.Send(path);
            }
            check(http.Next());

            client.SendCloseNotify();
            TlsEnd.Of(client, http).IsClean();
        });

        runner.Sample($"{label}: a request that comes in one read with the client's Finished is answered", () =>
        {
            if (ktls)
            {
                SampleRunner.NeedsKtls(sample);
            }
            using RawTlsStream client = RawTlsStream.ConnectWithFinished(start(), after: default, request: Http1.Request(path), alpn: "http/1.1");
            client.Socket.ReceiveTimeout = 10_000;
            var http = new Http1(client);

            Response? answer = http.Read();
            Assert.True(answer is not null, $"the request that came with the Finished went unanswered ({Ended(client)})");
            check(answer!);
        });

        runner.Sample($"{label}: a request that comes in one read with the client's close_notify is answered, then the server's close_notify and its FIN end the connection", () =>
        {
            using RawTlsStream client = Connect(sample, start, ktls);
            var http = new Http1(client);

            http.Send(path);
            check(http.Next());   // the handshake is behind it: the server is in its read loop

            Tcp.InOneSegment(client.Socket, () =>
            {
                http.Send(path);
                client.SendCloseNotify();
            });

            Response? answer = http.Read();
            Assert.True(answer is not null, $"the request that came with the close_notify went unanswered ({Ended(client)})");
            check(answer!);
            TlsEnd.Of(client, http).IsClean();
        });

        runner.Sample($"{label}: a connection that fails, here on the client's fatal alert, ends with the FIN alone, no close_notify", () =>
        {
            using RawTlsStream client = Connect(sample, start, ktls);
            var http = new Http1(client);

            http.Send(path);
            check(http.Next());

            client.SendFatalAlert(80);   // internal_error
            TlsEnd.Of(client, http).IsFinAlone();
        });

        if (!kernelRx)
        {
            return;
        }

        // Kernel receive ends a connection on the client's alert before the handler sees it; one the handoff left on
        // BoringSSL fails in the handler, which is the sample's own ending.
        runner.Sample($"{label}: a connection left on BoringSSL receive, its first record cut by the Finished's segment and finished 1.6 s later, that then fails ends with the FIN alone", () =>
        {
            SampleRunner.NeedsKtls(sample);
            byte[] request = Http1.Request(path);
            using RawTlsStream client = RawTlsStream.ConnectWithFinished(start(), after: default, request: request, alpn: "http/1.1",
                holdBack: request.Length / 2);
            client.Socket.ReceiveTimeout = 10_000;
            Thread.Sleep(1_600);   // past the receive handoff's bound: it waits about a second for the rest of a cut record
            client.SendHeld();
            var http = new Http1(client);
            check(http.Next());

            client.SendFatalAlert(80);   // internal_error
            TlsEnd.Of(client, http).IsFinAlone();
        });
    }

    private static RawTlsStream Connect(string sample, Func<int> start, bool ktls)
    {
        if (ktls)
        {
            SampleRunner.NeedsKtls(sample);
        }
        RawTlsStream client = RawTlsStream.Connect(start(), alpn: "http/1.1");
        client.Socket.ReceiveTimeout = 10_000;
        return client;
    }

    private static string Ended(RawTlsStream client)
        => client.CloseNotify ? "the server's close_notify came instead" : $"the stream ended with SSL error {client.LastError}";

    /// <summary>The answer is a 200 whose body is <paramref name="length"/> bytes.</summary>
    public static Action<Response> Ok(int length) => response =>
    {
        Assert.Equal(200, response.Status);
        Assert.Equal(length, response.Body.Length);
    };

    /// <summary>The answer is a 200 with this body.</summary>
    public static Action<Response> Ok(string body) => response =>
    {
        Assert.Equal(200, response.Status);
        Assert.Equal(body, Encoding.ASCII.GetString(response.Body));
    };
}
