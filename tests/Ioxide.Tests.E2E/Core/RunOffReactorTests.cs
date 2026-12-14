using System.Net.Sockets;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpConnection.RunOffReactorAsync{T}(Func{T})"/>: the work runs on the thread pool, the handler goes on on
/// its connection's reactor with the work's result or exception, and the reactor serves its other connections meanwhile.
/// </summary>
internal static class RunOffReactorTests
{
    private const string WorkFault = "thrown by the work";

    public static void Register(Runner runner)
    {
        runner.Test("offload: each overload runs its work off every reactor, then comes back to the connection's reactor with what it returned", () =>
        {
            int port = TestServer.Start(async conn =>
            {
                while (true)
                {
                    RecvSnapshot snapshot = await conn.ReadAsync();
                    Wire.ReadPath(conn, snapshot);
                    if (snapshot.IsClosed)
                    {
                        return;
                    }

                    Reactor home = conn.Reactor;
                    var seen = new List<string>();

                    string ran = "never ran";
                    await conn.RunOffReactorAsync(() => { ran = Where(home); });
                    seen.Add($"{ran}, then {Where(home)}");

                    string returned = await conn.RunOffReactorAsync(() => Where(home));
                    seen.Add($"{returned}, then {Where(home)}");

                    // Where they start, told past an await of their own: an await that didn't wait for them finds "never ran".
                    ran = "never ran";
                    await conn.RunOffReactorAsync(async () =>
                    {
                        string start = Where(home);
                        await Task.Delay(10);
                        ran = start;
                    });
                    seen.Add($"{ran}, then {Where(home)}");

                    returned = await conn.RunOffReactorAsync(async () =>
                    {
                        string start = Where(home);
                        await Task.Delay(10);
                        return start;
                    });
                    seen.Add($"{returned}, then {Where(home)}");

                    Wire.Write(conn, 200, string.Join("; ", seen));
                    await conn.FlushAsync();
                }
            });

            string expected = string.Join("; ", Enumerable.Repeat("off every reactor, then on its reactor", 4));
            foreach ((int status, string body) in Client.GetKeepAlive(port, "/", 3))
            {
                Assert.Equal(200, status);
                Assert.Equal(expected, body);
            }
        });

        runner.Test("offload: what the work throws is thrown at the await, on the connection's reactor", () =>
        {
            int port = TestServer.Start(async conn =>
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                Wire.ReadPath(conn, snapshot);
                Reactor home = conn.Reactor;
                var caught = new List<string>();

                try
                {
                    await conn.RunOffReactorAsync(ThrowFromTheWork);
                    caught.Add("nothing thrown");
                }
                catch (InvalidOperationException e) when (e.Message == WorkFault)
                {
                    caught.Add(Where(home));
                }

                try
                {
                    await conn.RunOffReactorAsync(async () =>
                    {
                        await Task.Delay(1);
                        throw new InvalidOperationException(WorkFault);
                    });
                    caught.Add("nothing thrown");
                }
                catch (InvalidOperationException e) when (e.Message == WorkFault)
                {
                    caught.Add(Where(home));
                }

                Wire.Write(conn, 200, string.Join("; ", caught));
                await conn.FlushAsync();
            });

            (int status, string body) = Client.Get(port, "/");
            Assert.Equal(200, status);
            Assert.Equal("on its reactor; on its reactor", body);
        });

        runner.Test("offload: awaited off the reactor, even once its work is done, it comes back to the connection's reactor", () =>
        {
            int port = TestServer.Start(async conn =>
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                Wire.ReadPath(conn, snapshot);
                Reactor home = conn.Reactor;

                await Task.Yield();   // to the thread pool
                string before = Where(home);
                string inside = await conn.RunOffReactorAsync(() => Where(home));
                string after = Where(home);

                // Done, and whatever it posted run, well before it is awaited: a task would be done by then, and go on where
                // it is awaited, on the thread pool.
                await Task.Yield();
                using var done = new ManualResetEventSlim();
                var run = conn.RunOffReactorAsync(() => done.Set());
                done.Wait();
                Thread.Sleep(20);
                await run;

                Wire.Write(conn, 200, $"{before}; {inside}; {after}; {Where(home)}");
                await conn.FlushAsync();
            });

            (int status, string body) = Client.Get(port, "/");
            Assert.Equal(200, status);
            Assert.Equal("off every reactor; off every reactor; on its reactor; on its reactor", body);
        });

        runner.Test("offload: while one connection's work runs, the reactor answers another of its connections", () =>
        {
            Assert.True(AnsweredWhileHeld(offload: true, waitMs: 10_000),
                "the second connection wasn't answered in 10 s while the first one's work ran off the reactor");
        });

        runner.Test("offload: control: the same work run inline keeps the reactor's other connection waiting until it ends", () =>
        {
            Assert.True(!AnsweredWhileHeld(offload: false, waitMs: 500),
                "the second connection was answered while the first one's work held the reactor, so the two weren't on one reactor");
        });

        runner.Test("offload: a reactor that stops while the work runs fails the await with ObjectDisposedException, instead of leaving the handler waiting", () =>
        {
            var holding = new ManualResetEventSlim();
            var release = new ManualResetEventSlim();
            var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            (int port, Reactor reactor, Thread thread) = TestServer.StartConfigured(async conn =>
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                if (Wire.ReadPath(conn, snapshot) != "/hold")
                {
                    return;
                }

                try
                {
                    await conn.RunOffReactorAsync(() =>
                    {
                        holding.Set();
                        release.Wait(TimeSpan.FromSeconds(30));
                    });
                    outcome.TrySetResult("came back");
                }
                catch (Exception e)
                {
                    outcome.TrySetResult(e.GetType().Name);
                }
            }, new ServerConfig
            {
                RecvBufferSize = 4096, RecvSlots = 256,
                Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64 },
            });

            using var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            Client.Send(client.GetStream(), "/hold");
            try
            {
                Assert.True(holding.Wait(10_000), "the work never started");
                reactor.Stop();
                Assert.True(thread.Join(TimeSpan.FromSeconds(10)), "the reactor did not stop");
            }
            finally
            {
                release.Set();
            }

            Assert.True(outcome.Task.Wait(10_000), "the handler never came back from its work, and nothing will ever run it now");
            Assert.Equal("ObjectDisposedException", outcome.Task.Result);
        });
    }

    // Two connections to a server of one reactor: the first one's work holds its thread until the test lets it go, as long
    // CPU work would, while the second asks for a quick answer. Whether that answer came, within waitMs, while the work was
    // held: the order of the two, not how fast either is.
    private static bool AnsweredWhileHeld(bool offload, int waitMs)
    {
        var holding = new ManualResetEventSlim();
        var release = new ManualResetEventSlim();
        void Hold()
        {
            holding.Set();
            release.Wait(TimeSpan.FromSeconds(30));
        }

        int port = TestServer.Start(async conn =>
        {
            RecvSnapshot snapshot = await conn.ReadAsync();
            if (Wire.ReadPath(conn, snapshot) == "/hold")
            {
                if (offload)
                {
                    await conn.RunOffReactorAsync(Hold);
                }
                else
                {
                    Hold();
                }
            }

            Wire.Write(conn, 200, "ok");
            await conn.FlushAsync();
        });

        using var held = new TcpClient();
        using var other = new TcpClient();
        try
        {
            held.Connect("127.0.0.1", port);
            held.ReceiveTimeout = 10_000;
            Client.Send(held.GetStream(), "/hold");
            Assert.True(holding.Wait(10_000), "the work never started");

            other.Connect("127.0.0.1", port);
            other.ReceiveTimeout = 10_000;
            Client.Send(other.GetStream(), "/");
            bool answered = other.Client.Poll(waitMs * 1000, SelectMode.SelectRead);

            release.Set();
            Assert.Equal((200, "ok"), Client.ReadResponse(held.GetStream()));
            Assert.Equal((200, "ok"), Client.ReadResponse(other.GetStream()));
            return answered;
        }
        finally
        {
            release.Set();   // a reactor held inline is let go whatever failed
        }
    }

    // Where the code calling it runs.
    private static string Where(Reactor home)
        => home.OnReactorThread ? "on its reactor" : Reactor.Current is null ? "off every reactor" : "on another reactor";

    private static int ThrowFromTheWork() => throw new InvalidOperationException(WorkFault);
}
