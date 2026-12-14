using System.Net.Sockets;
using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpConnection.RunOffReactorAsync{T}(Func{T})"/>: the work runs on the thread pool, and the handler goes on on
/// its connection's reactor with the work's result or exception.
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
                var seen = new List<string>();

                await Task.Yield();   // to the thread pool
                seen.Add(Where(home));
                seen.Add(await conn.RunOffReactorAsync(() => Where(home)));
                seen.Add(Where(home));

                // Done, and whatever it posted run, well before it is awaited: a task would be done by then, and go on where
                // it is awaited, on the thread pool. Both awaitables, the one with a result and the one without.
                using var done = new ManualResetEventSlim();
                await Task.Yield();
                OffReactorRun run = conn.RunOffReactorAsync(() => done.Set());
                done.Wait();
                Thread.Sleep(20);
                await run;
                seen.Add(Where(home));

                done.Reset();
                await Task.Yield();
                OffReactorRun<int> counted = conn.RunOffReactorAsync(() =>
                {
                    done.Set();
                    return 1;
                });
                done.Wait();
                Thread.Sleep(20);
                int one = await counted;
                seen.Add(one == 1 ? Where(home) : $"returned {one}");

                Wire.Write(conn, 200, string.Join("; ", seen));
                await conn.FlushAsync();
            });

            (int status, string body) = Client.Get(port, "/");
            Assert.Equal(200, status);
            Assert.Equal("off every reactor; off every reactor; on its reactor; on its reactor; on its reactor", body);
        });

        foreach (bool result in new[] { false, true })
        {
            runner.Test($"offload: a reactor that stops while the work runs fails the await with ObjectDisposedException, instead of leaving the handler waiting ({(result ? "with a result" : "no result")})", () =>
            {
                var holding = new ManualResetEventSlim();
                var release = new ManualResetEventSlim();
                var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
                void Hold()
                {
                    holding.Set();
                    release.Wait(TimeSpan.FromSeconds(30));
                }

                (int port, Reactor reactor, Thread thread) = TestServer.StartConfigured(async conn =>
                {
                    RecvSnapshot snapshot = await conn.ReadAsync();
                    if (Wire.ReadPath(conn, snapshot) != "/hold")
                    {
                        return;
                    }

                    try
                    {
                        if (result)
                        {
                            await conn.RunOffReactorAsync(() =>
                            {
                                Hold();
                                return 1;
                            });
                        }
                        else
                        {
                            await conn.RunOffReactorAsync(Hold);
                        }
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

        runner.Test("offload: work that returns a ValueTask is refused, as nothing would await it", () =>
        {
            // Refused before the connection is used, so an object that never served one will do.
            var conn = (TcpConnection)RuntimeHelpers.GetUninitializedObject(typeof(TcpConnection));
            Assert.Throws<ArgumentException>(() => conn.RunOffReactorAsync(() => new ValueTask()), "async () => await");
            Assert.Throws<ArgumentException>(() => conn.RunOffReactorAsync(() => new ValueTask<int>(1)), "async () => await");
        });
    }

    // Where the code calling it runs.
    private static string Where(Reactor home)
        => home.OnReactorThread ? "on its reactor" : Reactor.Current is null ? "off every reactor" : "on another reactor";

    private static int ThrowFromTheWork() => throw new InvalidOperationException(WorkFault);
}
