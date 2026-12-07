using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// A connection that something else than its reading handler flushes, while that handler waits in a read: a broadcast from
/// another thread, a timer of the reactor it was accepted on. A flush asked for while the connection is between two
/// reactors is queued where the connection was, under a place it no longer has there, and the reactor it comes to sends
/// it (Reactor.Adopt): whoever waits for it is told, once, and the bytes arrive whole, however the move ends.
/// </summary>
/// <remarks>The controls next to them are the same without the move under way.</remarks>
internal static class MoveFlushTests
{
    // How long a flush may take that takes none.
    private const int FlushedWithinMs = 2_000;

    public static void Register(Runner runner)
    {
        foreach ((string mode, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            if (skip)
            {
                continue;
            }

            runner.Test($"move flush: control: one from another thread while a read waits, on a connection that has moved, is sent ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                for (int i = 0; i < 20; i++)
                {
                    Moves.To(conn, fleet.Reactors[i % 2]);
                    AssertSent(client, Task.Run(() => Say(conn, "push")));
                }
            });

            runner.Test($"move flush: one from another thread while its connection is between two reactors is sent ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                Task said;
                using (InTransit(conn, fleet.B))
                {
                    said = Task.Run(() => Say(conn, "push"));
                    AwaitAskedFor(conn);
                }
                AssertSent(client, said);
            });
        }

        runner.Test("move flush: one from the old reactor's thread, while its connection is between two, is sent", () =>
        {
            using var fleet = new MoveFleet(2, ReadOnly);
            (Socket client, TcpConnection conn) = fleet.Connect();
            Task said = Task.CompletedTask;
            using (InTransit(conn, fleet.B))
            {
                Moves.On(fleet.A, () => said = Say(conn, "push"));   // on the thread it has just left
            }
            AssertSent(client, said);
        });

        runner.Test("move flush: one through a pipe, from another thread while its connection is between two reactors, is sent", () =>
        {
            // Per connection: every connection of the fleet runs this handler, those Connect lets go of too.
            var pipes = new ConcurrentDictionary<TcpConnection, TcpConnectionDualPipe>();
            using var fleet = new MoveFleet(2, async conn =>
            {
                var pipe = pipes[conn] = new TcpConnectionDualPipe(conn);
                while (!(await pipe.Input.ReadAsync()).IsCompleted)
                {
                }
            });
            (Socket client, TcpConnection conn) = fleet.Connect();
            Task said;
            using (InTransit(conn, fleet.B))
            {
                TcpConnectionDualPipe pipe = pipes[conn];   // there: its handler waits in a read
                said = Task.Run(async () => await pipe.Output.WriteAsync("push"u8.ToArray()));
                AwaitAskedFor(conn);
            }
            AssertSent(client, said);
        });

        runner.Test("move flush: after one from another thread while its connection is between two reactors, it can be flushed again", () =>
        {
            using var fleet = new MoveFleet(2, ReadOnly);
            (Socket client, TcpConnection conn) = fleet.Connect();
            Task first;
            using (InTransit(conn, fleet.B))
            {
                first = Task.Run(() => Say(conn, "first"));
                AwaitAskedFor(conn);
            }
            Moves.WaitFor(conn, Moves.None);
            Thread.Sleep(50);
            Task second = Task.Run(() => Say(conn, "push"));   // taken: the one before was sent where it arrived
            Assert.True(Task.WaitAll([first, second], FlushedWithinMs), "a flush never completed");
            Assert.Equal("firstpush", MoveFleet.Receive(client, 9));
        });

        RegisterEnds(runner);
        RegisterWhole(runner);

        runner.Test("move flush: control: whoever waits for one from another thread, while its connection is between two reactors, is told, at the latest when the connection ends", () =>
        {
            using var fleet = new MoveFleet(2, ReadOnly);
            (Socket client, TcpConnection conn) = fleet.Connect();
            Task said;
            using (InTransit(conn, fleet.B))
            {
                said = Task.Run(() => Say(conn, "push"));
                AwaitAskedFor(conn);
            }
            Moves.WaitFor(conn, Moves.None);
            client.Dispose();
            Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
            MoveFleet.AwaitLive(fleet.B, 0);
        });

        runner.Test("move flush: control: pushed to from other threads while moved all the time, pinned connections get everything", () =>
        {
            using var fleet = new MoveFleet(3, conn =>
            {
                conn.Pinned = true;
                return ReadOnly(conn);
            });
            (Socket Client, TcpConnection Conn)[] all = Enumerable.Range(0, 16).Select(_ => fleet.Connect(fleet.Reactors[Random.Shared.Next(3)])).ToArray();
            using var shuffle = new Moves.Shuffle(fleet.Reactors);
            Task[] pushing = all.Select(pair => Task.Run(async () =>
            {
                for (int i = 0; i < 500; i++)
                {
                    await Say(pair.Conn, "push").WaitAsync(TimeSpan.FromMilliseconds(FlushedWithinMs));
                    Assert.Equal("push", MoveFleet.Receive(pair.Client, 4));
                }
            })).ToArray();
            Assert.True(Task.WaitAll(pushing, 60_000), "a push was never sent");
            Assert.Equal(0L, shuffle.Made);
        });

        runner.Test("move flush: control: pushed to while moved all the time, from its own reactor each time, connections get everything", () =>
        {
            using var fleet = new MoveFleet(3, ReadOnly);
            (Socket Client, TcpConnection Conn)[] all = Enumerable.Range(0, 16).Select(_ => fleet.Connect(fleet.Reactors[Random.Shared.Next(3)])).ToArray();
            using var shuffle = new Moves.Shuffle(fleet.Reactors);
            Task[] pushing = all.Select(pair => Task.Run(async () =>
            {
                for (int i = 0; i < 300; i++)
                {
                    await Task.Run(async () =>
                    {
                        await MoveFleet.Home(pair.Conn);
                        await Say(pair.Conn, "push");
                    }).WaitAsync(TimeSpan.FromMilliseconds(FlushedWithinMs));
                    Assert.Equal("push", MoveFleet.Receive(pair.Client, 4));
                }
            })).ToArray();
            Assert.True(Task.WaitAll(pushing, 60_000), "a push was never sent");
            Assert.True(shuffle.Made > 20, $"only {shuffle.Made} moves were made");
        });
    }


    // A flush asked for in transit, in every way a move can end: the connection let go of, either stopping, its peer gone,
    // a send that stays in flight, a send timeout, sent home, closed for want of room.
    private static void RegisterEnds(Runner runner)
    {
        foreach ((string mode, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            runner.Test($"move flush: let go of with one asked for in transit: the bytes, then the end ({mode})", () =>
            {
                var end = new TaskCompletionSource();   // inline: the handler ends on the thread that completes it
                using var fleet = new MoveFleet(2, conn => ReadOnlyUntil(conn, end.Task), config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                Task said;
                using (InTransit(conn, fleet.B))
                {
                    said = Say(conn, "push");
                    end.SetResult();   // the handler ends: its release, made where the connection lands, half-closes behind the flush
                    Thread.Sleep(20);
                }
                Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
                Assert.Equal("push", MoveFleet.Receive(client, 4));
                Assert.Equal(0, client.Receive(new byte[4]));
                client.Dispose();
                MoveFleet.AwaitLive(fleet.A, 0);
                MoveFleet.AwaitLive(fleet.B, 0);
            }, skip);

            runner.Test($"move flush: a pipe's writer completed from another thread in transit, then let go of on the reactor it came to, ahead of the end held where it was: the bytes, then the end ({mode})", () =>
            {
                var end = new TaskCompletionSource();   // inline: the handler ends on the thread that completes it
                var pipes = new ConcurrentDictionary<TcpConnection, TcpConnectionDualPipe>();
                using var fleet = new MoveFleet(2, async conn =>
                {
                    var pipe = pipes[conn] = new TcpConnectionDualPipe(conn);
                    await Task.WhenAny(pipe.Input.ReadAsync().AsTask(), end.Task);   // ends with its read still parked
                }, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                Moves.Held a;
                using (InTransit(conn, fleet.B))
                {
                    a = Moves.Hold(fleet.A);   // the end of a Complete from this thread goes where it sees the connection, A
                    TcpConnectionDualPipe pipe = pipes[conn];
                    pipe.Output.Write("push"u8);
                    pipe.Output.Complete();
                }
                using (a)
                {
                    Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));
                    end.SetResult();   // its release goes to B, where the connection is now, ahead of the end held on A
                    Assert.True(SpinWait.SpinUntil(() => conn.IsClosed, 5_000), "the handler was never let go");
                }
                Assert.Equal("push", MoveFleet.Receive(client, 4));
                Assert.Equal(0, client.Receive(new byte[4]));
                client.Dispose();
                MoveFleet.AwaitLive(fleet.A, 0);
                MoveFleet.AwaitLive(fleet.B, 0);
            }, skip);

            // As the release above, with Abort(): it decides the FIN on B, ahead of the end held on A, behind the flush that
            // Complete asked for from the test thread and that followed the connection there.
            runner.Test($"move flush: a pipe's writer completed from another thread in transit, then aborted on the reactor it came to, ahead of the end held where it was: the bytes, then the end ({mode})", () =>
            {
                var pipes = new ConcurrentDictionary<TcpConnection, TcpConnectionDualPipe>();
                using var fleet = new MoveFleet(2, async conn =>
                {
                    var pipe = pipes[conn] = new TcpConnectionDualPipe(conn);
                    await pipe.Input.ReadAsync();   // the abort ends it
                }, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                Moves.Held a;
                using (InTransit(conn, fleet.B))
                {
                    a = Moves.Hold(fleet.A);   // the end of a Complete from this thread goes where it sees the connection, A
                    TcpConnectionDualPipe pipe = pipes[conn];
                    pipe.Output.Write("push"u8);
                    pipe.Output.Complete();
                }
                using (a)
                {
                    Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));
                    conn.Abort();   // posted to B, where the connection is now
                    Assert.True(SpinWait.SpinUntil(() => conn.IsClosed, 5_000), "the abort never ended the connection");
                }
                Assert.Equal("push", MoveFleet.Receive(client, 4));
                Assert.Equal(0, client.Receive(new byte[4]));
                client.Dispose();
                MoveFleet.AwaitLive(fleet.A, 0);
                MoveFleet.AwaitLive(fleet.B, 0);
            }, skip);

            runner.Test($"move flush: the target stops with one asked for in transit: whoever waits for it is told ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                Task said;
                using (InTransit(conn, fleet.B))
                {
                    said = Say(conn, "push");
                    fleet.B.Stop();
                }
                Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
                Assert.True(fleet.Threads[1].Join(5_000), "the stop never ended");
                Assert.Equal(0, Moves.LiveOn(fleet.B));
            }, skip);

            runner.Test($"move flush: the giver stops with one asked for in transit: it is sent ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                Task said;
                using (InTransit(conn, fleet.B))
                {
                    fleet.A.Stop();
                    Assert.True(fleet.Threads[0].Join(5_000), "the stop never ended");
                    said = Say(conn, "push");
                    Thread.Sleep(20);
                }
                Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
                Assert.Equal("push", MoveFleet.Receive(client, 4));
            }, skip);

            runner.Test($"move flush: reset by its peer with one asked for in transit: whoever waits for it is told, and nothing is left ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                Task said;
                using (InTransit(conn, fleet.B))
                {
                    said = Say(conn, "push");
                    client.LingerState = new LingerOption(true, 0);
                    client.Close();
                    Thread.Sleep(20);
                }
                Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
                MoveFleet.AwaitLive(fleet.A, 0);
                MoveFleet.AwaitLive(fleet.B, 0);
            }, skip);

            runner.Test($"move flush: a big one asked for in transit, to a client not reading, then moved on, arrives whole ({mode})", () =>
            {
                const int Big = 8 << 20;
                using var fleet = new MoveFleet(3, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                var bytes = new byte[Big];
                for (int i = 0; i < Big; i++)
                {
                    bytes[i] = (byte)(i * 31 + (i >> 11));
                }
                Task said;
                using (InTransit(conn, fleet.B))
                {
                    said = Task.Run(async () =>
                    {
                        conn.Write(bytes);
                        await conn.FlushAsync();
                    });
                    Assert.True(SpinWait.SpinUntil(() => ArmedOf(conn) == 1, 5_000), "the flush was never armed");
                }
                Assert.True(SpinWait.SpinUntil(() => ArmedOf(conn) == 2, 5_000), "the reactor it came to never took the flush");
                Assert.True(Moves.Begin(conn, fleet.Reactors[2], patient: true), "the next move was refused");
                Moves.WaitFor(conn, Moves.Waiting);
                var buffer = new byte[64 * 1024];
                for (int got = 0; got < Big;)
                {
                    int n = client.Receive(buffer);
                    Assert.True(n > 0 && buffer.AsSpan(0, n).SequenceEqual(bytes.AsSpan(got, n)), $"wrong bytes at {got}");
                    got += n;
                }
                Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
                Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.Reactors[2]), 5_000), "it never went on once the send was over");
            }, skip);

            runner.Test($"move flush: a send timeout ends one whose flush was asked for in transit ({mode})", () =>
            {
                ServerConfig c = config();
                using var fleet = new MoveFleet(2, ReadOnly, c with { Tcp = c.Tcp! with { SendTimeoutMs = 700 } });
                (Socket client, TcpConnection conn) = fleet.Connect();
                Task said;
                using (InTransit(conn, fleet.B))
                {
                    said = Task.Run(async () =>
                    {
                        conn.Write(new byte[8 << 20]);
                        await conn.FlushAsync();
                    });
                    Assert.True(SpinWait.SpinUntil(() => ArmedOf(conn) == 1, 5_000), "the flush was never armed");
                }
                Assert.True(said.Wait(10_000), "whoever waits for the flush was never told");
                MoveFleet.AwaitLive(fleet.B, 0);
            }, skip);
        }

        bool cannotRunOut = !TestServer.KernelAtLeast(6, 12) || !LockedMemory.CanRunOut;

        runner.Test("move flush: sent home with one asked for in transit: it is sent from there", () =>
        {
            using var fleet = new MoveFleet(2, ReadOnly, MoveFleet.Incremental(room: 4));
            (Socket client, TcpConnection conn) = fleet.Connect();
            MoveFleet.AwaitLive(fleet.B, 0);
            Moves.Held b = InTransit(conn, fleet.B);
            Task said = Say(conn, "push");
            Moves.Held a = Moves.Hold(fleet.A);
            using (LockedMemory.None())
            {
                b.Dispose();
                Moves.On(fleet.B, static () => { });
            }
            a.Dispose();
            Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
            Assert.Equal("push", MoveFleet.Receive(client, 4));
            Assert.True(Moves.IsOn(conn, fleet.A), Moves.Describe(conn));
        }, cannotRunOut);
        runner.Test("move flush: closed for want of room with one asked for in transit: whoever waits for it is told", () =>
        {
            using var fleet = new MoveFleet(2, ReadOnly, MoveFleet.Incremental(room: 4));
            (Socket client, TcpConnection conn) = fleet.Connect();
            MoveFleet.AwaitLive(fleet.B, 0);
            Moves.Held b = InTransit(conn, fleet.B);
            Task said = Say(conn, "push");
            using (LockedMemory.None())
            {
                b.Dispose();
                Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
            }
            MoveFleet.AwaitLive(fleet.A, 0);
            MoveFleet.AwaitLive(fleet.B, 0);
        }, cannotRunOut);
    }

    // The arm's order: whoever takes an armed flush - the reactor it is queued to, or one its connection has just come to -
    // finds it whole. Here a thread takes it whenever it can, as soon as it is armed, while the reactor's own thread flushes
    // a connection that is in no table, so that nothing is queued and that thread is the only one to take anything.
    private static void RegisterWhole(Runner runner)
    {
        runner.Test("move flush: whoever takes an armed flush finds it whole", () =>
        {
            // The two threads spin at each other: on one CPU they meet only when one is preempted.
            if (Environment.ProcessorCount < 2)
            {
                throw new SkipException($"{Environment.ProcessorCount} CPU: a taker and a flusher on one CPU meet only when one is preempted");
            }
            var reactor = new Reactor(0, new ServerConfig { ReactorCount = 2, Tcp = new TcpOptions { WriteOverflow = WriteOverflowStrategy.Segmented }, Udp = null });
            var conn = new TcpConnection(reactor, -1, 64, 8, WriteOverflowStrategy.Segmented);
            RefsOf(conn) = 2;
            long taken = 0;
            string? wrong = null;
            int expected = 0;
            bool over = false;
            var taker = new Thread(() =>
            {
                while (!Volatile.Read(ref over))
                {
                    if (ClaimOf(conn))
                    {
                        int got = Volatile.Read(ref InFlightOf(conn));
                        int want = Volatile.Read(ref expected);
                        if (got != want)
                        {
                            wrong ??= $"{got} bytes in flight, not {want} (flush {taken})";
                        }
                        taken++;
                        CompleteFlushOf(conn);
                    }
                }
            }) { IsBackground = true };   // never one that keeps the process from ending
            taker.Start();
            ThreadOf(reactor) = Environment.CurrentManagedThreadId;
            var random = new Random(1);
            var clock = System.Diagnostics.Stopwatch.StartNew();
            try
            {
                for (int i = 0; i < 300_000 && wrong is null && clock.ElapsedMilliseconds < 10_000; i++)
                {
                    int n = random.Next(1, 60);
                    Volatile.Write(ref expected, n);
                    conn.Write(new byte[n]);
                    ValueTask flush = conn.FlushAsync();
                    var spin = new SpinWait();
                    while (!flush.IsCompleted)
                    {
                        spin.SpinOnce(-1);
                    }
                    flush.GetAwaiter().GetResult();
                }
            }
            finally
            {
                Volatile.Write(ref over, true);
                taker.Join();
            }
            Assert.True(wrong is null, wrong ?? "");
            Assert.True(taken > 0, "nothing was taken");
        });
    }

    // The connection given to a reactor that is held, until disposed.
    private static Moves.Held InTransit(TcpConnection conn, Reactor target)
    {
        Moves.Held held = Moves.Hold(target);
        Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");
        Assert.True(Moves.Begin(conn, target), "the move was refused");
        Moves.WaitFor(conn, Moves.Given);
        return held;
    }

    // Until the flush another thread asks for is under way.
    private static void AwaitAskedFor(TcpConnection conn)
        => Assert.True(SpinWait.SpinUntil(() => Moves.FlushOutstandingOf(conn), 5_000), "the flush was never asked for");

    private static void AssertSent(Socket client, Task said)
    {
        Assert.True(said.Wait(FlushedWithinMs), "the flush never completed");
        Assert.Equal("push", MoveFleet.Receive(client, 4));
    }

    private static async Task Say(TcpConnection conn, string text)
    {
        conn.Write(Encoding.ASCII.GetBytes(text));
        await conn.FlushAsync();
    }

    // Waits in reads, and leaves the writing to others.
    private static async Task ReadOnly(TcpConnection conn)
    {
        while ((await MoveFleet.ReadText(conn)).Length > 0)
        {
        }
    }

    // The same, until end completes: then it ends where end was completed, its read still parked.
    private static async Task ReadOnlyUntil(TcpConnection conn, Task end)
    {
        Task<string> read = MoveFleet.ReadText(conn);
        while (await Task.WhenAny(read, end) == read && read.Result.Length > 0)
        {
            read = MoveFleet.ReadText(conn);
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushArmed")]
    private static extern ref int ArmedOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_refs")]
    private static extern ref int RefsOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "WriteInFlight")]
    private static extern ref int InFlightOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "TryClaimFlush")]
    private static extern bool ClaimOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "CompleteFlush")]
    private static extern void CompleteFlushOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_reactorThreadId")]
    private static extern ref int ThreadOf(Reactor reactor);
}
