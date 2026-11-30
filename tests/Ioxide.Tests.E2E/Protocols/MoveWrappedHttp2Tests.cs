using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using ioxide;
using ioxide.http2;
using ioxide.nghttp2;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// An HTTP/2 stack over a pipe other than ioxide's two, whose connection keeps moving: an <c>SslStream</c>'s, as
/// Playground/Http2/SslStream serves, and the application's own around ours, as one that counts or logs would be. The
/// stack stays on the reactor it began on, and what it reads and flushes crosses to the connection's. An application
/// pins such a connection: a peer sending faster than that reactor reads would fill the connection's recv queue
/// (MoveHttp2OverPipesTests' pending tests). These move it anyway, with requests that don't fill the queue, so that what
/// the stack flushes from its reactor is seen to reach the connection wherever it is.
/// </summary>
internal static class MoveWrappedHttp2Tests
{
    private sealed class Around(IDuplexPipe inner) : IDuplexPipe
    {
        public PipeReader Input => inner.Input;
        public PipeWriter Output => inner.Output;
    }

    private sealed class StreamDuplexPipe(Stream stream) : IDuplexPipe   // Playground/Http2/SslStream's
    {
        public PipeReader Input { get; } = PipeReader.Create(stream, new StreamPipeReaderOptions(leaveOpen: true));
        public PipeWriter Output { get; } = PipeWriter.Create(stream, new StreamPipeWriterOptions(leaveOpen: true));
    }

    private static void RegisterSsl(Runner runner)
    {
        foreach (bool native in new[] { false, true })
        {
            runner.Test($"move h2 ({(native ? "nghttp2" : "http2")}, over an SslStream, as Playground/Http2/SslStream): many requests while it is moved all the time are each answered", () =>
            {
                (string certPath, string keyPath) = TestCert.Ensure();
                var certificate = X509Certificate2.CreateFromPemFile(certPath, keyPath);
                certificate = X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pfx), null);
                static async ValueTask<string> Answer(string path)
                {
                    await new RingTimer(Reactor.Current!).DelayAsync(1);
                    return path;
                }
                using var fleet = new MoveFleet(4, async conn =>
                {
                    SslStream? ssl = null;
                    try
                    {
                        conn.Pinned = true;
                        ssl = new SslStream(new TcpConnectionStream(conn), leaveInnerStreamOpen: false);
                        await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificate = certificate, ApplicationProtocols = [SslApplicationProtocol.Http2] });
                        conn.Pinned = false;
                        var pipe = new StreamDuplexPipe(ssl);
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
                        ssl?.Dispose();
                        conn.DecRef();
                    }
                });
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
                bool over = Task.WaitAll(callers, 60_000);
                Console.WriteLine($"   {done} answered, {failed} of 16 callers gave up ({first}), {shuffle.Made} moves");
                Assert.True(over, "callers were still waiting after 60 s");
                Assert.True(failed == 0, $"{failed} callers never got an answer");
                Assert.Equal(16 * 120, done);
                Assert.True(shuffle.Made > 20, $"only {shuffle.Made} moves");
            });
        }
    }

    public static void Register(Runner runner)
    {
        RegisterSsl(runner);
        foreach (bool native in new[] { false, true })
        {
            foreach (bool wrapped in new[] { false, true })
            {
                runner.Test($"move h2 ({(native ? "nghttp2" : "http2")}, {(wrapped ? "over a pipe around ours" : "over ours")}): many requests while it is moved all the time are each answered", () =>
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
                    using var fleet = new MoveFleet(4, async conn =>
                    {
                        try
                        {
                            IDuplexPipe pipe = new TcpConnectionDualPipe(conn);
                            if (wrapped) pipe = new Around(pipe);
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
                    });
                    using HttpClient client = new(new SocketsHttpHandler())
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
                                Assert.Equal(path, await client.GetStringAsync($"http://127.0.0.1:{fleet.Port}{path}"));
                                Interlocked.Increment(ref done);
                            }
                            catch (Exception e)
                            {
                                if (Interlocked.Increment(ref failed) == 1) first = e.GetType().Name + ": " + e.Message;
                                return;
                            }
                        }
                    })).ToArray();
                    bool over = Task.WaitAll(callers, 60_000);
                    Console.WriteLine($"   {done} answered, {failed} of 16 callers gave up ({first}), {shuffle.Made} moves");
                    Assert.True(over, "callers were still waiting after 60 s");
                    Assert.True(failed == 0, $"{failed} callers never got an answer");
                    Assert.Equal(16 * 120, done);
                    Assert.True(shuffle.Made > 20, $"only {shuffle.Made} moves");
                });
            }
        }
    }
}
