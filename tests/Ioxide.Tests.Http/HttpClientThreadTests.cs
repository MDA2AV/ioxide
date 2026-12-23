using System.Collections.Concurrent;
using System.Text;
using ioxide;
using ioxide.httpclient;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// The clients and threads other than their reactor's: a call made on one, and a completion that arrives on one.
/// A pool, its connections and a client's origins belong to the reactor and take no lock, so each has to be
/// carried there.
/// </summary>
internal static class HttpClientThreadTests
{
    public static void Register(Runner runner)
    {
        runner.Test("httpclient h1: a pool disposed from another thread is disposed on its reactor", () =>
        {
            int origin = TestServer.Start(TestOrigins.Route(_ => (200, "", "ok")));
            string outcome = OnReactor.Run(async reactor =>
            {
                HttpClientPool pool = HttpClientPool.Start(reactor, new HttpClientOptions { Port = (ushort)origin, PoolSize = 1 });
                (await pool.GetAsync("/")).Dispose();   // its one connection is idle again

                int idle = pool.IdleCount;
                OnReactor.CallFromAnotherThread(pool.Dispose);
                int held = pool.IdleCount;
                await TestServer.LaterPass();
                return $"idle {idle}, while the reactor was held {held}, after {pool.IdleCount}";
            });

            Assert.Equal("idle 1, while the reactor was held 1, after 0", outcome);
        });

        runner.Test("ring client: a request made on another thread opens its origin's pool on the reactor", () =>
        {
            int origin = TestServer.Start(TestOrigins.Route(_ => (200, "", "ok")));
            string outcome = OnReactor.Run(async reactor =>
            {
                RingHttpClient http = RingHttpClient.Start(reactor);
                ValueTask<HttpClientResponse> call = OnReactor.CallFromAnotherThread(() => http.GetAsync($"http://127.0.0.1:{origin}/"));
                int held = http.OriginCount;
                using HttpClientResponse response = await call;
                return $"{response.Status}, origins while the reactor was held {held}, after {http.OriginCount}";
            });

            Assert.Equal("200, origins while the reactor was held 0, after 1", outcome);
        });

        runner.Test("ring client: a client disposed from another thread is disposed on its reactor", () =>
        {
            int origin = TestServer.Start(TestOrigins.Route(_ => (200, "", "ok")));
            string outcome = OnReactor.Run(async reactor =>
            {
                RingHttpClient http = RingHttpClient.Start(reactor);
                (await http.GetAsync($"http://127.0.0.1:{origin}/")).Dispose();

                int origins = http.OriginCount;
                OnReactor.CallFromAnotherThread(http.Dispose);
                int held = http.OriginCount;
                await TestServer.LaterPass();
                return $"origins {origins}, while the reactor was held {held}, after {http.OriginCount}";
            });

            Assert.Equal("origins 1, while the reactor was held 1, after 0", outcome);
        });

        runner.Test("ring client: requests to a name whose lookup fails on the resolver's thread all fail with its reason, and its pool is dropped", () =>
        {
            // A .test name fails in the resolver after the call has returned, where .invalid fails before it does, so
            // the failure comes back on the resolver's thread while the other requests wait on the same pool. The
            // trailing dot makes it absolute, so no search domain is looked up too.
            const string Name = "ioxide-unresolvable.test.";
            const int Requests = 512;
            string outcome = OnReactor.Run(async reactor =>
            {
                await TestServer.LaterPass();   // the harness gives OnStart 10 s, and the resolver may take longer
                using var reports = new FailedOpenReports();
                // One connection, as .NET looks a name up one call after another: a slow resolver would take minutes over 64.
                RingHttpClient http = RingHttpClient.Start(reactor, new RingHttpClientOptions
                    { Pool = new HttpClientOptions { PoolSize = 1, AcquireTimeoutMs = 1_000 } });
                Task<string>[] failures = [.. Enumerable.Range(0, Requests).Select(_ => FailureOf(http, $"http://{Name}/"))];

                // Held here until the first lookup is over, its failure posted or already reported, the reactor fails no request
                // before the pool has the reason, however slow the resolver.
                Assert.True(SpinWait.SpinUntil(() => OnReactor.PostsQueued(reactor) > 0 || !reports.MadeOnReactor.IsEmpty, 60_000),
                    "the lookup took over 60 s");

                var timer = new RingTimer(reactor);
                long deadline = Native.MonotonicMs + 40_000;
                while ((failures.Any(f => !f.IsCompleted) || http.OriginCount > 0) && Native.MonotonicMs < deadline)
                {
                    await timer.DelayAsync(20);
                }

                string[] ended = [.. failures.Where(f => f.IsCompleted).Select(f => f.Result)];
                string[] others = [.. ended.Where(failure => !failure.Contains($"could not resolve {Name}"))];
                bool onReactor = !reports.MadeOnReactor.IsEmpty && reports.MadeOnReactor.All(on => on);
                return $"failed lookups handled on the reactor: {onReactor}, {ended.Length - others.Length} requests failed with the reason, "
                     + $"{Requests - ended.Length} never ended, origins {http.OriginCount}"
                     + (others.Length == 0 ? "" : $"; {others.Length} ended otherwise, first: {others[0]}");
            }, timeoutMs: 110_000);

            Assert.Equal($"failed lookups handled on the reactor: True, {Requests} requests failed with the reason, 0 never ended, origins 0", outcome);
        });
    }

    // How a request ended: the message it failed with, or the status it was answered with.
    private static async Task<string> FailureOf(RingHttpClient http, string url)
    {
        try
        {
            using HttpClientResponse response = await http.GetAsync(url);
            return $"answered {response.Status}";
        }
        catch (Exception e)
        {
            return $"{e.GetType().Name}: {e.Message}";
        }
    }

    /// <summary>Stderr while it is held, passed on. A pool says there that an open failed, on the thread that handled the failure.</summary>
    private sealed class FailedOpenReports : TextWriter
    {
        private readonly TextWriter _stderr = Console.Error;

        /// <summary>For each failed open, whether it was reported on a reactor's thread.</summary>
        public readonly ConcurrentQueue<bool> MadeOnReactor = new();

        public FailedOpenReports() => Console.SetError(this);

        public override Encoding Encoding => _stderr.Encoding;

        public override void Write(char value) => _stderr.Write(value);

        public override void WriteLine(string? line)
        {
            if (line?.Contains("IOX-HTTPC-001") == true)
            {
                MadeOnReactor.Enqueue(Reactor.Current is not null);
            }
            _stderr.WriteLine(line);
        }

        protected override void Dispose(bool disposing) => Console.SetError(_stderr);
    }
}
