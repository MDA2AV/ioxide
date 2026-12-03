using System.Net.Sockets;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// The arrival's pickup (Reactor.Adopt): what a connection brings along when it comes to a reactor - a flush asked for
/// on its way, a send that ended on its way and whose waiter has not been told, a half-close deferred behind either - on
/// the paths <see cref="MoveFlushTests"/> leaves out: a flush asked for on the taker's own thread before it takes the
/// connection, a vectored or zero-copy one, a send's end that arrives at a stop, a let go of or a peer's half-close in
/// transit, and a flush asked for as the connection arrives, over and over: on running reactors, and as a litmus of the
/// real arrival against the arm, round after round, on two that don't run.
/// </summary>
internal static class MovePickupTests
{
    private const int FlushedWithinMs = 2_000;
    private const int EndsWithinMs = 5_000;

    public static void Register(Runner runner)
    {
        foreach ((string mode, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            // On the taker's thread the connection is still the giver's: the flush is queued there, under no place,
            // and the taker finds it armed once it takes the connection.
            runner.Test($"move pickup: one asked for on the taker's own thread, before it takes the connection, is sent once it does ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");

                using var given = new ManualResetEventSlim();
                using var asked = new ManualResetEventSlim();
                Task said = Task.CompletedTask;
                fleet.B.ScheduleOnReactor(_ =>
                {
                    given.Wait(10_000);   // the arrival is posted behind this
                    said = Say(conn, "push");
                    asked.Set();
                }, null);
                Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                given.Set();
                Assert.True(asked.Wait(5_000), "the taker never asked for the flush");
                AssertSent(client, said, "push");
                Moves.WaitFor(conn, Moves.None);
                Assert.True(Moves.IsOn(conn, fleet.B), Moves.Describe(conn));
            }, skip);

            // A zero-copy send is the taker's from its submission to its notification.
            runner.Test($"move pickup: a zero-copy one asked for in transit is sent whole, and the connection moves on after it ({mode})", () =>
            {
                ServerConfig c = config();
                using var fleet = new MoveFleet(2, ReadOnly, c with { Tcp = c.Tcp! with { ZeroCopySend = true } });
                (Socket client, TcpConnection conn) = fleet.Connect();
                byte[] bytes = Pattern(64 * 1024, 7);
                Task said;
                using (InTransit(conn, fleet.B))
                {
                    said = Task.Run(async () =>
                    {
                        conn.Write(bytes);
                        await conn.FlushAsync();
                    });
                    AwaitArmed(conn);
                }
                Assert.True(said.Wait(FlushedWithinMs), "the flush never completed");
                AssertBytes(client, bytes);
                Moves.To(conn, fleet.A);
                AssertSent(client, Task.Run(() => Say(conn, "next")), "next");
            }, skip);

            runner.Test($"move pickup: whoever waits for a send that ended on its way to a reactor that stops before taking it is told once, there ({mode})", () =>
            {
                using var errors = new ErrWatch();
                var flushing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var flushed = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                var ended = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                using var fleet = new MoveFleet(2, conn => BigThenRead(conn, flushing, flushed, ended), config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                client.Send("go"u8);
                Assert.True(flushing.Task.Wait(5_000), "the handler never flushed");
                Assert.True(Moves.Begin(conn, fleet.B, patient: true), "the move was refused");
                Moves.WaitFor(conn, Moves.Waiting);

                Moves.Held b = Moves.Hold(fleet.B);
                AssertBytes(client, null, Big);   // the send ends, and the connection goes with it
                Moves.WaitFor(conn, Moves.Given);
                Assert.True(Moves.FlushOutstandingOf(conn), "the flush's waiter was told already, so this proves nothing");
                fleet.B.Stop();
                b.Dispose();

                Assert.True(flushed.Task.Wait(EndsWithinMs), "whoever waits for the flush was never told");
                Assert.Equal(1, flushed.Task.Result);
                Assert.True(ended.Task.Wait(EndsWithinMs), "the handler never ended");
                Assert.True(ended.Task.Result, "the read after the flush found the connection open");
                Assert.True(fleet.Threads[1].Join(EndsWithinMs), "the stop never ended");
                Assert.Equal(0, Moves.LiveOn(fleet.B));
                AssertClosed(client);
                errors.AssertNone();
                (Socket next, TcpConnection _) = fleet.Connect(fleet.A);
                Assert.Equal("0alive", MoveFleet.Exchange(next, "alive"));
            }, skip);

            // The handler ends while the end of its send is on its way: its release goes to where the connection lands, and
            // the half-close waits there until the flush's waiter has been told.
            runner.Test($"move pickup: let go of while the end of its send is on its way: told, then the end ({mode})", () =>
            {
                using var errors = new ErrWatch();
                var flushing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var flushed = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                var end = new TaskCompletionSource();   // inline: the handler ends on the thread that completes it
                using var fleet = new MoveFleet(2, conn => BigThenEnd(conn, flushing, flushed, end.Task), config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                client.Send("go"u8);
                Assert.True(flushing.Task.Wait(5_000), "the handler never flushed");
                Assert.True(Moves.Begin(conn, fleet.B, patient: true), "the move was refused");
                Moves.WaitFor(conn, Moves.Waiting);

                using (Moves.Hold(fleet.B))
                {
                    AssertBytes(client, null, Big);
                    Moves.WaitFor(conn, Moves.Given);
                    Assert.True(Moves.FlushOutstandingOf(conn), "the flush's waiter was told already, so this proves nothing");
                    end.SetResult();   // the handler ends here, its flush in flight
                    Thread.Sleep(300);   // past a tick of the reactor it left
                }

                Assert.True(flushed.Task.Wait(EndsWithinMs), "whoever waits for the flush was never told");
                Assert.Equal(1, flushed.Task.Result);
                Assert.Equal(0, client.Receive(new byte[16]));   // the half-close
                client.Dispose();
                MoveFleet.AwaitLive(fleet.A, 0);
                MoveFleet.AwaitLive(fleet.B, 0);
                errors.AssertNone();
            }, skip);

            runner.Test($"move pickup: half-closed by its peer with one asked for in transit: the bytes still reach the peer, then it ends ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                Task said;
                using (InTransit(conn, fleet.B))
                {
                    said = Task.Run(() => Say(conn, "push"));
                    AwaitArmed(conn);
                    client.Shutdown(SocketShutdown.Send);
                    Thread.Sleep(20);
                }
                Assert.True(said.Wait(FlushedWithinMs), "the flush never completed");
                Assert.Equal("push", MoveFleet.Receive(client, 4));
                Assert.Equal(0, client.Receive(new byte[16]));
                MoveFleet.AwaitLive(fleet.A, 0);
                MoveFleet.AwaitLive(fleet.B, 0);
            }, skip);

            // The arm and the arrival race: the arm reads where to go after it is armed, and the arrival looks for an armed
            // flush after it has put up the new place, so one of the two sends it, and only one.
            runner.Test($"move pickup: one asked for as its connection arrives is sent once, move after move ({mode})", () =>
            {
                using var errors = new ErrWatch();
                using var fleet = new MoveFleet(2, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                var random = new Random(5);
                for (int i = 0; i < 400; i++)
                {
                    Reactor target = fleet.Reactors[(i + 1) % 2];
                    using var go = new ManualResetEventSlim();
                    int armSpin = random.Next(0, 4_000), releaseSpin = random.Next(0, 4_000);
                    Task said;
                    using (Moves.Held held = InTransit(conn, target))
                    {
                        var asking = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
                        var thread = new Thread(() =>
                        {
                            go.Wait();
                            Thread.SpinWait(armSpin);
                            asking.SetResult(Say(conn, $"{i % 10}abc"));
                        }) { IsBackground = true };
                        thread.Start();
                        go.Set();
                        Thread.SpinWait(releaseSpin);
                        held.Dispose();
                        Assert.True(asking.Task.Wait(5_000), "the flush was never asked for");
                        said = asking.Task.Result;
                    }
                    Assert.True(said.Wait(FlushedWithinMs), $"move {i}: the flush never completed: {Moves.Describe(conn)}");
                    Assert.Equal($"{i % 10}abc", MoveFleet.Receive(client, 4));
                    Moves.WaitFor(conn, Moves.None);
                }
                Assert.Equal(0, client.Available);   // nothing sent twice
                errors.AssertNone();
            }, skip);

            // The same, with the flush asked for the moment the taker has given the connection its slot, which is the
            // middle of the arrival: past the place, before the reactor it is on (ArriveOn) and the look for an armed flush.
            runner.Test($"move pickup: one asked for the moment the taker gives the connection its slot is sent once, move after move ({mode})", () =>
            {
                using var errors = new ErrWatch();
                using var fleet = new MoveFleet(2, ReadOnly, config());
                (Socket client, TcpConnection conn) = fleet.Connect();
                for (int i = 0; i < 300; i++)
                {
                    Reactor target = fleet.Reactors[(i + 1) % 2];
                    var asking = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
                    int spinning = 0;
                    using (Moves.Held held = InTransit(conn, target))
                    {
                        Assert.Equal(-1, Volatile.Read(ref Moves.SlotOf(conn)));
                        byte[] text = Encoding.ASCII.GetBytes($"{i % 10}xyz");
                        var thread = new Thread(() =>
                        {
                            conn.Write(text);   // staged ahead, so the flush is asked for as soon as the slot is seen
                            Volatile.Write(ref spinning, 1);
                            long until = Environment.TickCount64 + 5_000;
                            while (Volatile.Read(ref Moves.SlotOf(conn)) == -1 && Environment.TickCount64 < until)
                            {
                            }
                            asking.SetResult(conn.FlushAsync().AsTask());
                        }) { IsBackground = true };
                        thread.Start();
                        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref spinning) == 1, 5_000), "the asking thread never started");
                        held.Dispose();
                        Assert.True(asking.Task.Wait(5_000), "the flush was never asked for");
                    }
                    Assert.True(asking.Task.Result.Wait(FlushedWithinMs), $"move {i}: the flush never completed: {Moves.Describe(conn)}");
                    Assert.Equal($"{i % 10}xyz", MoveFleet.Receive(client, 4));
                    Moves.WaitFor(conn, Moves.None);
                }
                Assert.Equal(0, client.Available);
                errors.AssertNone();
            }, skip);

            // The stop has closed what it held by the time the connection comes: the arrival alone closes it, and the
            // flush it brings is told.
            runner.Test($"move pickup: one asked for in transit, arriving once a stop has closed the rest, is told, and nothing is left ({mode})", () =>
            {
                using var errors = new ErrWatch();
                using var closing = new ManualResetEventSlim();
                using var given = new ManualResetEventSlim();
                using var fleet = new MoveFleet(2, ReadOnly, config(), (i, reactor) =>
                {
                    if (i == 1)
                    {
                        reactor.AddStopper(() =>
                        {
                            StopRequestedOf(reactor) = false;   // as it was when the giver asked
                            closing.Set();
                            given.Wait(10_000);
                            StopRequestedOf(reactor) = true;
                        });
                    }
                });
                (Socket client, TcpConnection conn) = fleet.Connect();
                Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");
                fleet.B.Stop();
                Assert.True(closing.Wait(5_000), "the stop never began");
                Assert.True(Moves.Begin(conn, fleet.B), "the move was refused");
                Moves.WaitFor(conn, Moves.Given);
                Task said = Task.Run(() => Say(conn, "push"));
                AwaitArmed(conn);
                given.Set();

                Assert.True(said.Wait(EndsWithinMs), "whoever waits for the flush was never told");
                Assert.True(fleet.Threads[1].Join(EndsWithinMs), "the stop never ended");
                Assert.Equal(0, Moves.LiveOn(fleet.B));
                AssertClosed(client);
                errors.AssertNone();
            }, skip);
        }

        RegisterLitmus(runner);

        // Shared ring only: a ring per connection makes every connection grow its slab instead.
        runner.Test("move pickup: a segmented one asked for in transit, spilled past the slab, arrives whole, and so does the next", () =>
        {
            ServerConfig config = MoveFleet.Shared(new TcpOptions { WriteSlabSize = 1024, PoolMax = 64, WriteOverflow = WriteOverflowStrategy.Segmented });
            using var fleet = new MoveFleet(2, ReadOnly, config);
            (Socket client, TcpConnection conn) = fleet.Connect();
            byte[] bytes = Pattern(300 * 1024, 3);
            Task said;
            using (InTransit(conn, fleet.B))
            {
                said = Task.Run(async () =>
                {
                    conn.Write(bytes);
                    await conn.FlushAsync();
                });
                AwaitArmed(conn);
                Assert.True(VectoredOf(conn), "the flush does not span segments, so this proves nothing");
            }
            Assert.True(said.Wait(FlushedWithinMs), "the flush never completed");
            AssertBytes(client, bytes);

            byte[] next = Pattern(70 * 1024, 11);
            using (InTransit(conn, fleet.A))
            {
                said = Task.Run(async () =>
                {
                    conn.Write(next);
                    await conn.FlushAsync();
                });
                AwaitArmed(conn);
            }
            Assert.True(said.Wait(FlushedWithinMs), "the second flush never completed");
            AssertBytes(client, next);
        });
    }

    // The arm against the arrival, round after round, with nothing else in between: one thread asks for a flush as any
    // other thread would, while the taker's thread brings the connection in through the real arrival (Reactor.Adopt) and
    // then drains both reactors' flush queues, as its loop and the giver's would. Neither reactor runs: the taker's ring is
    // one made on its thread, whose operations, on no descriptor, fail. Each round the flush has to have been taken, by
    // the arrival or by the queue it went to. The arm reading where to go before it arms, or the arrival looking for an
    // armed flush before it is on the new reactor, loses it.
    private static void RegisterLitmus(Runner runner)
    {
        runner.Test("move pickup: an arrival finds the flush armed, or the arm reads the new place, round after round", () =>
        {
            const int Rounds = 200_000;   // or as many as fit in 15 s, on a box with fewer cores to spare
            var config = new ServerConfig { ReactorCount = 2, Tcp = new TcpOptions(), Udp = null };
            var giver = new Reactor(0, config);
            var taker = new Reactor(1, config);
            var conn = new TcpConnection(giver, -1, 64, 8);
            Type arrivalType = typeof(Reactor).GetNestedType("Arrival", BindingFlags.NonPublic)!;
            object arrival = Activator.CreateInstance(arrivalType, taker, conn, false, giver)!;
            byte[] payload = "push"u8.ToArray();
            int round = 0, asked = 0, over = 0;
            long byArrival = 0, byQueue = 0;
            string? wrong = null;

            var arming = new Thread(() =>
            {
                var random = new Random(2);
                for (int r = 1; ; r++)
                {
                    var spin = new SpinWait();
                    while (Volatile.Read(ref round) < r)
                    {
                        if (Volatile.Read(ref over) != 0)
                        {
                            return;
                        }
                        spin.SpinOnce(sleep1Threshold: -1);   // yields, where the other thread needs the core
                    }
                    Thread.SpinWait(random.Next(0, 24));
                    try
                    {
                        conn.Write(payload);
                        _ = conn.FlushAsync();
                    }
                    catch (Exception e)
                    {
                        Interlocked.CompareExchange(ref wrong, $"round {r}: the flush threw: {e}", null);
                    }
                    Volatile.Write(ref asked, r);
                }
            }) { IsBackground = true, Name = "litmus-arm" };

            var taking = new Thread(() =>
            {
                Ring? ring = null;
                try
                {
                    ring = Ring.Create(64);   // its thread's own, as a reactor's is
                    RingOf(taker) = ring;
                    ThreadOf(giver) = ThreadOf(taker) = Environment.CurrentManagedThreadId;
                    var random = new Random(3);
                    long until = Environment.TickCount64 + 15_000;
                    for (int r = 1; r <= Rounds && Environment.TickCount64 < until; r++)
                    {
                        // Idle and on its way from the giver, in nobody's table, nothing asked for.
                        ArmedOf(conn) = 0;
                        InProgressOf(conn) = 0;
                        WriteHeadOf(conn) = 0;
                        WriteTailOf(conn) = 0;
                        InFlightOf(conn) = 0;
                        ReactorOf(conn) = giver;
                        Moves.SlotOf(conn) = -1;
                        Volatile.Write(ref round, r);

                        Thread.SpinWait(random.Next(0, 24));
                        AdoptOf(taker, arrival);
                        bool arrivalTook = Volatile.Read(ref ArmedOf(conn)) == 2;   // nothing else takes it before the drains

                        var spin = new SpinWait();
                        while (Volatile.Read(ref asked) < r)
                        {
                            if (Volatile.Read(ref wrong) is not null)
                            {
                                return;
                            }
                            spin.SpinOnce(sleep1Threshold: -1);
                        }
                        DrainFlushQOf(taker);
                        DrainFlushQOf(giver);
                        int state = Volatile.Read(ref ArmedOf(conn));
                        if (state != 2)
                        {
                            Interlocked.CompareExchange(ref wrong, $"round {r}: the flush was lost (state {state}), taken {byArrival} times by the arrival and {byQueue} by the queue before", null);
                            return;
                        }
                        if (arrivalTook)
                        {
                            byArrival++;
                        }
                        else
                        {
                            byQueue++;
                        }

                        ring.SubmitAndWait(0);   // the send and the recv, on no descriptor, fail at once
                        ring.CqAdvance(ring.CqReady());
                        int slot = Moves.SlotOf(conn);
                        SlotsOf(taker)[slot] = null;
                        FreeSlotsOf(taker).Push(slot);
                    }
                }
                catch (Exception e)
                {
                    Interlocked.CompareExchange(ref wrong, $"the taker threw: {e}", null);
                }
                finally
                {
                    Volatile.Write(ref over, 1);
                    RingOf(taker) = null!;
                    ring?.Dispose();
                }
            }) { IsBackground = true, Name = "litmus-take" };

            taking.Start();
            arming.Start();
            Assert.True(taking.Join(60_000) && arming.Join(10_000), "the rounds never ended");
            Console.WriteLine($"   {byArrival + byQueue} rounds: taken {byArrival} times by the arrival, {byQueue} by the queue");
            Assert.True(wrong is null, wrong ?? "");
            Assert.True(byArrival + byQueue >= 2_000, $"only {byArrival + byQueue} rounds in the time given");
            Assert.True(byArrival > 0 && byQueue > 0, $"taken {byArrival} times by the arrival and {byQueue} by the queue: the two never raced");
        });
    }

    private const int Big = 4 * 1024 * 1024;

    // Reads "go", flushes a lot while a read waits, and reports where the flush's waiter was told and whether the read
    // that waited found the connection closed. Anything else it answers once, with the digit of its reactor.
    // Asks for a big send, and ends with it in flight once end completes, where end was completed.
    private static async Task BigThenEnd(TcpConnection conn, TaskCompletionSource flushing, TaskCompletionSource<int> flushed, Task end)
    {
        if (await MoveFleet.ReadText(conn) != "go")
        {
            return;
        }
        _ = MoveFleet.ReadText(conn);   // parked to the end
        conn.Write(new byte[Big]);
        _ = conn.FlushAsync().AsTask().ContinueWith(_ => flushed.SetResult(Reactor.Current?.ShardIndex ?? -1),
            TaskContinuationOptions.ExecuteSynchronously);
        flushing.SetResult();
        await end;
    }

    private static async Task BigThenRead(TcpConnection conn, TaskCompletionSource flushing, TaskCompletionSource<int> flushed,
        TaskCompletionSource<bool> ended)
    {
        try
        {
            string first = await MoveFleet.ReadText(conn);
            if (first != "go")
            {
                if (first.Length > 0)
                {
                    conn.Write(Encoding.ASCII.GetBytes($"{Reactor.Current!.ShardIndex}{first}"));
                    await conn.FlushAsync();
                }
                return;
            }
            Task<string> read = MoveFleet.ReadText(conn);
            conn.Write(new byte[Big]);
            ValueTask flush = conn.FlushAsync();
            flushing.SetResult();
            await flush;
            flushed.SetResult(Reactor.Current?.ShardIndex ?? -1);
            ended.SetResult((await read).Length == 0);
        }
        catch (Exception e)
        {
            flushed.TrySetException(e);
            ended.TrySetException(e);
        }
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

    private static void AwaitArmed(TcpConnection conn)
        => Assert.True(SpinWait.SpinUntil(() => ArmedOf(conn) == 1, 5_000), "the flush was never armed");

    private static void AssertSent(Socket client, Task said, string text)
    {
        Assert.True(said.Wait(FlushedWithinMs), "the flush never completed");
        Assert.Equal(text, MoveFleet.Receive(client, text.Length));
    }

    // The bytes, whole and in order; or so many of anything.
    private static void AssertBytes(Socket client, byte[]? bytes, int length = 0)
    {
        length = bytes?.Length ?? length;
        var buffer = new byte[64 * 1024];
        for (int got = 0; got < length;)
        {
            int n = client.Receive(buffer, 0, Math.Min(buffer.Length, length - got), SocketFlags.None);
            Assert.True(n > 0, $"closed after {got} of {length} bytes");
            Assert.True(bytes is null || buffer.AsSpan(0, n).SequenceEqual(bytes.AsSpan(got, n)), $"wrong bytes at {got}");
            got += n;
        }
    }

    private static void AssertClosed(Socket client)
    {
        try
        {
            Assert.Equal(0, client.Receive(new byte[16]));
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionReset)
        {
            // a stop resets
        }
    }

    private static byte[] Pattern(int length, int seed)
    {
        var bytes = new byte[length];
        for (int i = 0; i < length; i++)
        {
            bytes[i] = (byte)(i * seed + (i >> 9));
        }
        return bytes;
    }

    private static async Task Say(TcpConnection conn, string text)
    {
        conn.Write(Encoding.ASCII.GetBytes(text));
        await conn.FlushAsync();
    }

    private static async Task ReadOnly(TcpConnection conn)
    {
        while ((await MoveFleet.ReadText(conn)).Length > 0)
        {
        }
    }

    /// <summary>
    /// What reactors write to stderr meanwhile: a posted callback that threw (an arrival among them) or a handler that
    /// failed shows there, a flush told twice among them, whose second SetResult throws.
    /// </summary>
    private sealed class ErrWatch : IDisposable
    {
        private readonly TextWriter _was = Console.Error;
        private readonly StringWriter _seen = new();

        public ErrWatch() => Console.SetError(new Tee(_was, _seen));

        public void AssertNone()
        {
            string seen;
            lock (_seen)
            {
                seen = _seen.ToString();
            }
            Assert.True(!seen.Contains("threw") && !seen.Contains("Exception"), $"a reactor reported: {seen}");
        }

        public void Dispose() => Console.SetError(_was);

        private sealed class Tee(TextWriter first, StringWriter second) : TextWriter
        {
            public override Encoding Encoding => first.Encoding;

            public override void Write(char value)
            {
                first.Write(value);
                lock (second)
                {
                    second.Write(value);
                }
            }

            public override void Write(string? value)
            {
                first.Write(value);
                lock (second)
                {
                    second.Write(value);
                }
            }

            public override void WriteLine(string? value)
            {
                first.WriteLine(value);
                lock (second)
                {
                    second.WriteLine(value);
                }
            }
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushArmed")]
    private static extern ref int ArmedOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushVectored")]
    private static extern ref bool VectoredOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_stopRequested")]
    private static extern ref bool StopRequestedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushInProgress")]
    private static extern ref int InProgressOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "WriteHead")]
    private static extern ref int WriteHeadOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "WriteTail")]
    private static extern ref int WriteTailOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "WriteInFlight")]
    private static extern ref int InFlightOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_reactor")]
    private static extern ref Reactor ReactorOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_reactorThreadId")]
    private static extern ref int ThreadOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ring")]
    private static extern ref Ring RingOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slots")]
    private static extern ref TcpConnection?[] SlotsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeSlots")]
    private static extern ref Stack<int> FreeSlotsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainFlushQ")]
    private static extern void DrainFlushQOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Adopt")]
    private static extern void AdoptOf(Reactor reactor, [UnsafeAccessorType("ioxide.Reactor+Arrival, ioxide")] object arrival);
}
