using System.IO.Pipelines;
using System.Net;
using ioxide;
using ioxide.http2;
using ioxide.timer;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// The keep-alive limit (Http2Options.MaxRequestsPerConnection) with HttpClient at the other end, and more requests at a
/// time than the limit. The server only sends a GOAWAY, so the rest is the client's: it moves to a new connection, loses no
/// request on the way, and closes the one it was asked to leave. Http2KeepAliveLimitTests (Unit) has what the server sends,
/// and that it ends no connection for the limit: one that ends here was closed by HttpClient.
/// </summary>
internal static class Http2KeepAliveLimitClientTests
{
    public static void Register(Runner runner)
    {
        foreach (bool overTls in new[] { false, true })
        {
            foreach ((int limit, int atOnce, int each, int answerAfterMs) in new[] { (3, 40, 5, 50), (50, 100, 20, 0) })
            {
                (bool tls, int max, int callers, int calls, int delayMs) = (overTls, limit, atOnce, each, answerAfterMs);
                runner.Test($"h2 keep-alive limit over {(tls ? "TLS" : "TCP")}: HttpClient with {callers} requests at a time, {callers * calls} in all, against MaxRequestsPerConnection {max}, loses none, and each connection that reached it ends", () =>
                    Exchange(tls, max, callers, calls, delayMs));
            }
        }
    }

    private static void Exchange(bool tls, int limit, int callers, int calls, int answerAfterMs)
    {
        int atLimit = 0, closed = 0;   // connections that reached the limit, and those of them that have ended
        int port = Start(tls, async (pipe, reactor) =>
        {
            int served = 0;
            await new Http2Connection(pipe, new Http2Options { MaxRequestsPerConnection = limit }).RunAsync(async _ =>
            {
                if (++served == limit)
                {
                    Interlocked.Increment(ref atLimit);
                }
                if (answerAfterMs > 0)
                {
                    await new RingTimer(reactor).DelayAsync(answerAfterMs);   // so the GOAWAY goes out with requests in flight
                }
                return Http2Response.Text("answered");
            });
            if (served >= limit)
            {
                Interlocked.Increment(ref closed);
            }
        });

        using var client = new HttpClient(new SocketsHttpHandler { SslOptions = { RemoteCertificateValidationCallback = (_, _, _, _) => true } })
        {
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Timeout = TimeSpan.FromSeconds(20),
        };
        string url = $"{(tls ? "https" : "http")}://127.0.0.1:{port}/";
        int failed = 0;
        string? firstFailure = null;
        Task[] running = [.. Enumerable.Range(0, callers).Select(async _ =>
        {
            for (int i = 0; i < calls; i++)
            {
                try
                {
                    Assert.Equal("answered", await client.GetStringAsync(url));
                }
                catch (Exception e)
                {
                    Interlocked.Increment(ref failed);
                    Interlocked.CompareExchange(ref firstFailure, e.GetBaseException().Message, null);
                }
            }
        })];

        Assert.True(Task.WaitAll(running, 60_000), "the requests were not all answered in time");
        Assert.True(failed == 0, $"{failed} of {callers * calls} requests failed, the first with: {firstFailure}");
        Assert.True(Volatile.Read(ref atLimit) > 0, "no connection reached the limit");

        // Well inside ReadTimeoutMs, 60 s, after which the server would have closed them.
        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref closed) == Volatile.Read(ref atLimit), 10_000),
            $"{closed} of the {atLimit} connections that reached the limit have ended");
    }

    // One reactor serving each connection over ioxide's TCP pipe, or its TLS one.
    private static int Start(bool tls, Func<IDuplexPipe, Reactor, Task> serve)
    {
        TlsService? service = null;
        return TestServer.Start(async conn =>
        {
            if (!tls)
            {
                await serve(new TcpConnectionDualPipe(conn), conn.Reactor);
                return;
            }

            ioxide.tls.TlsSession session;
            try
            {
                session = await service!.AcceptAsync(conn);
            }
            catch (IOException)
            {
                return;   // the harness's readiness probe, which leaves without a handshake
            }
            await using var pipe = new TlsConnectionDualPipe(conn, session);
            await serve(pipe, conn.Reactor);
        }, tls ? reactor =>
        {
            (string certificate, string key) = TestCert.Ensure();
            service = TlsService.Start(reactor, new TlsOptions { CertificatePath = certificate, KeyPath = key, Alpn = ["h2"] });
        } : null);
    }
}
