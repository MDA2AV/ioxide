using System.IO.Pipelines;
using System.Net;
using System.Text;
using ioxide;
using ioxide.http2;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// An HTTP/2 stack over a pipe other than ioxide's two, whose connection keeps moving: the application's own around
/// ours, as one that counts or logs would be. The stack stays on the reactor it began on, and what it reads and flushes
/// crosses to the connection's. An application pins such a connection: a peer sending faster than that reactor reads
/// would fill the connection's recv queue (MoveHttp2OverPipesTests' pending tests). These move it anyway, with requests
/// that don't fill the queue, so that what the stack flushes from its reactor is seen to reach the connection wherever
/// it is.
/// </summary>
internal static class MoveWrappedHttp2Tests
{
    private sealed class Around(IDuplexPipe inner) : IDuplexPipe
    {
        public PipeReader Input => inner.Input;
        public PipeWriter Output => inner.Output;
    }

    // A wrapper that passes ioxide's pipe's host through: the stack is served there, as over ioxide's own pipe.
    private sealed class HostedAround(IRingHostedPipe inner) : IRingHostedPipe
    {
        public PipeReader Input => inner.Input;
        public PipeWriter Output => inner.Output;
        public IRingHost RingHost => inner.RingHost;
    }

    public static void Register(Runner runner)
    {
        // The last two are given a host of the wrong reactor's on purpose: a pipe that says its host is served there,
        // whatever host it is given.
        foreach ((string over, bool wrapped, bool hosted, bool givenAnother) in new[]
        {
            ("over ours", false, true, false),
            ("over a pipe around ours", true, false, false),
            ("over a pipe around ours that passes its host through", true, true, false),
            ("over ours, given another reactor as its host", false, true, true),
            ("over a pipe around ours that passes its host through, given another reactor as its host", true, true, true),
        })
        {
            runner.Test($"move h2 (http2, {over}): many requests while it is moved all the time are each answered{(hosted ? ", each on the connection's reactor" : "")}", () =>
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
                int elsewhere = 0;   // requests dispatched on a reactor other than the connection's
                Reactor? another = null;   // the fleet's first reactor, once there is a fleet
                using var fleet = new MoveFleet(4, async conn =>
                {
                    var ours = new TcpConnectionDualPipe(conn);
                    IDuplexPipe pipe = !wrapped ? ours : hosted ? new HostedAround(ours) : new Around(ours);
                    Http2Connection h2 = givenAnother ? new Http2Connection(pipe, another!) : new Http2Connection(pipe);
                    await h2.RunAsync(async r =>
                    {
                        if (Reactor.Current != conn.Reactor)
                        {
                            Interlocked.Increment(ref elsewhere);
                        }
                        return Http2Response.Text(await Answer(Encoding.ASCII.GetString(r.Path.Span)));
                    });
                });
                another = fleet.A;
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
                Console.WriteLine($"   {done} answered, {failed} of 16 callers gave up ({first}), {shuffle.Made} moves, {elsewhere} dispatched off the connection's reactor");
                Assert.True(over, "callers were still waiting after 60 s");
                Assert.True(failed == 0, $"{failed} callers never got an answer");
                Assert.Equal(16 * 120, done);
                if (hosted)
                {
                    Assert.True(elsewhere == 0, $"{elsewhere} requests were dispatched on a reactor the connection had left");
                }
                Assert.True(shuffle.Made > 20, $"only {shuffle.Made} moves");
            });
        }
    }
}
