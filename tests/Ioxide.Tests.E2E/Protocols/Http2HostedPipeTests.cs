using System.IO.Pipelines;
using System.Net;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.http2;

namespace Ioxide.Tests;

/// <summary>
/// A pipe that says its host (IRingHostedPipe) is served there, on its connection's reactor: a wrapper around ioxide's
/// pipe that passes its host through, as ioxide's own pipe, wherever RunAsync is begun and whatever host the stack is
/// given. Begun on the thread pool with no host given, the stack goes to that reactor before its first read, so it has
/// no reactor to learn from a read and nothing to say on stderr.
/// </summary>
internal static class Http2HostedPipeTests
{
    // What a stack that took its reactor from a read writes, once a process.
    private const string LearnedWarning = "IOX-H2-001";

    private const int Callers = 4;
    private const int RequestsEach = 25;

    /// <summary>A wrapper that passes ioxide's pipe's host through.</summary>
    private sealed class HostedAround(IRingHostedPipe inner) : IRingHostedPipe
    {
        public PipeReader Input => inner.Input;
        public PipeWriter Output => inner.Output;
        public IRingHost RingHost => inner.RingHost;
    }

    public static void Register(Runner runner)
    {
        runner.Test("h2 RunAsync begun on the thread pool over a pipe around ours that passes its host through, given no host (http2): every request is dispatched on the connection's reactor, and nothing is said on stderr", () =>
            Serve(wrapped: true, givenAnother: false, onPool: true));

        runner.Test("h2 over ours, given another reactor as its host (http2): every request is dispatched on the connection's reactor, not the one given", () =>
            Serve(wrapped: false, givenAnother: true, onPool: false));

        runner.Test("h2 over a pipe around ours that passes its host through, given another reactor as its host (http2): every request is dispatched on the connection's reactor, not the one given", () =>
            Serve(wrapped: true, givenAnother: true, onPool: false));
    }

    // Two reactors, so there is another one to give; requests from a few callers at once, on the connection HttpClient opens.
    private static void Serve(bool wrapped, bool givenAnother, bool onPool)
    {
        var reactors = new Reactor[2];
        int dispatched = 0, elsewhere = 0;
        string where = "";

        // Once a process: as if no stack had taken its reactor from a read yet, so one that does here says so.
        typeof(Http2Connection).GetField("_hostLearnedReported", BindingFlags.NonPublic | BindingFlags.Static)!.SetValue(null, 0);
        string said;
        using (var stderr = new StderrCapture())
        {
            using var fleet = new MoveFleet(2, async conn =>
            {
                var ours = new TcpConnectionDualPipe(conn);
                IDuplexPipe pipe = wrapped ? new HostedAround(ours) : ours;
                Reactor another = reactors.Single(r => !ReferenceEquals(r, conn.Reactor));
                if (onPool)
                {
                    await LeaveReactor();   // as a handler that awaited something another thread completed
                }
                Http2Connection h2 = givenAnother ? new Http2Connection(pipe, another) : new Http2Connection(pipe);
                await h2.RunAsync(request =>
                {
                    Interlocked.Increment(ref dispatched);
                    if (!ReferenceEquals(Reactor.Current, conn.Reactor) && Interlocked.Increment(ref elsewhere) == 1)
                    {
                        where = Reactor.Current is { } current ? $"reactor {current.ShardIndex}" : "no reactor's thread";
                    }
                    return Http2Response.Text(Encoding.ASCII.GetString(request.Path.Span));
                });
            }, onStart: (i, reactor) => reactors[i] = reactor);

            using HttpClient client = new(new SocketsHttpHandler())
            {
                BaseAddress = new Uri($"http://127.0.0.1:{fleet.Port}"),
                DefaultRequestVersion = HttpVersion.Version20,
                DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Timeout = TimeSpan.FromSeconds(20),
            };
            Task[] callers = Enumerable.Range(0, Callers).Select(i => Task.Run(async () =>
            {
                for (int n = 0; n < RequestsEach; n++)
                {
                    string path = $"/{i}/{n}";
                    Assert.Equal(path, await client.GetStringAsync(path));
                }
            })).ToArray();
            Assert.True(Task.WaitAll(callers, 60_000), "a caller was still waiting after 60 s");
            said = stderr.Text;
        }

        Assert.Equal(Callers * RequestsEach, Volatile.Read(ref dispatched));
        bool learned = said.Contains(LearnedWarning, StringComparison.Ordinal);
        Assert.True(Volatile.Read(ref elsewhere) == 0 && !learned,
            $"{elsewhere} of {Callers * RequestsEach} requests were dispatched off the connection's reactor{(elsewhere > 0 ? $", the first on {where}" : "")}, "
            + $"and the stack {(learned ? $"said it took its reactor from a read: {said.Trim()}" : "said nothing on stderr")}");
    }

    private static ConfiguredTaskAwaitable LeaveReactor() => Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
}
