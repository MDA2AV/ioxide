using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Text;
using ioxide;
using ioxide.http2;
using ioxide.nghttp2;
using ioxide.timer;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// MoveWrappedHttp2Tests' "over a pipe around ours", around a TLS pipe. The stack doesn't know the pipe, so
/// it stays on the reactor it began on while the connection keeps moving: each read that has to decrypt crosses to the
/// connection's reactor (TlsDecryptingPipeReader.FillOnReactor) and back, each flush is encrypted there (BoringSSL) or armed
/// on the stack's reactor and sent by the connection's (kTLS send). An application pins such a connection, as
/// MoveWrappedHttp2Tests says; these move it with requests that don't fill its recv queue.
/// </summary>
internal static class MoveWrappedTlsHttp2Tests
{
    private sealed class Around(IDuplexPipe inner) : IDuplexPipe
    {
        public PipeReader Input => inner.Input;
        public PipeWriter Output => inner.Output;
    }

    public static void Register(Runner runner)
    {
        bool ktls = Sidecars.KtlsAvailable();
        (string Name, bool KernelTx, bool KernelRx, bool Skip)[] modes =
        [
            ("BoringSSL", false, false, false),
            ("kTLS send", true, false, !ktls),
            ("kTLS both ways", true, true, !ktls),
        ];
        foreach ((string mode, bool kernelTx, bool kernelRx, bool skip) in modes)
        {
            foreach (bool native in new[] { false, true })
            {
                runner.Test($"move h2 ({(native ? "nghttp2" : "http2")}, over a pipe around a TLS one, {mode}): many requests while it is moved all the time are each answered", () =>
                {
                    static async ValueTask<string> Answer(string path)
                    {
                        if (path.Length % 2 == 0)
                        {
                            await new RingTimer(Reactor.Current!).DelayAsync(1);
                        }
                        else
                        {
                            await Task.Delay(1).ConfigureAwait(false);
                        }
                        return path;
                    }
                    (string certificate, string key) = TestCert.Ensure();
                    var services = new TlsService[4];
                    using var fleet = new MoveFleet(4, async conn =>
                    {
                        try
                        {
                            ioxide.tls.TlsSession session;
                            try
                            {
                                session = await services[Reactor.Current!.ShardIndex].AcceptAsync(conn);
                            }
                            catch (IOException)
                            {
                                return;
                            }
                            await using var tls = new TlsConnectionDualPipe(conn, session);
                            var pipe = new Around(tls);
                            if (native)
                            {
                                await new Nghttp2Connection(pipe).RunAsync(async r => Nghttp2Response.Text(await Answer(Encoding.ASCII.GetString(r.Path.Span))));
                            }
                            else
                            {
                                await new Http2Connection(pipe).RunAsync(async r => Http2Response.Text(await Answer(Encoding.ASCII.GetString(r.Path.Span))));
                            }
                        }
                        finally
                        {
                            conn.DecRef();
                        }
                    }, null, (i, reactor) => services[i] = TlsService.Start(reactor, new TlsOptions
                    {
                        CertificatePath = certificate, KeyPath = key, Alpn = ["h2"], KernelTx = kernelTx, KernelRx = kernelRx,
                    }));
                    using HttpClient client = new(new SocketsHttpHandler { SslOptions = new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = (_, _, _, _) => true } })
                    {
                        DefaultRequestVersion = HttpVersion.Version20,
                        DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
                        Timeout = TimeSpan.FromSeconds(8),
                    };
                    using var shuffle = new Moves.Shuffle(fleet.Reactors);
                    int done = 0, failed = 0;
                    string first = "";
                    Task[] callers = Enumerable.Range(0, 16).Select(i => Task.Run(async () =>
                    {
                        for (int n = 0; n < 120; n++)
                        {
                            string path = $"/{i}/{n}";
                            try
                            {
                                Assert.Equal(path, await client.GetStringAsync($"https://127.0.0.1:{fleet.Port}{path}"));
                                Interlocked.Increment(ref done);
                            }
                            catch (Exception e)
                            {
                                if (Interlocked.Increment(ref failed) == 1) first = e.GetType().Name + ": " + e.Message;
                                return;
                            }
                        }
                    })).ToArray();
                    Task.WaitAll(callers, 60_000);
                    Console.WriteLine($"   {done} answered, {failed} of 16 callers gave up ({first}), {shuffle.Made} moves");
                    Assert.True(failed == 0, $"{failed} callers never got an answer");
                    Assert.True(shuffle.Made > 10, $"only {shuffle.Made} moves were made");
                }, skip);
            }
        }
    }
}
