using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// What a reactor sends once it has taken a flush - the one its queue entry reaches, or the one its connection comes to
/// (Reactor.Adopt): the slab, grown; segments, by SENDMSG; zero-copy; short sends, and a send that goes on as its
/// connection moves on. An entry that names another live connection of a reactor, as one read half-way through an
/// arrival can. A send that ends as its connection is handed to a reactor that is stopping. A file read beside it all.
/// </summary>
internal static class MoveSendTests
{
    public static void Register(Runner runner)
    {
        RegisterInTransit(runner);
        RegisterStrays(runner);
        RegisterWhole(runner);
        RegisterStoppingTaker(runner);
        RegisterFileReads(runner);
    }

    // Every way a flush is sent, which the reactor that takes it reads off the connection: slab, length, iovec, flags.
    private static IEnumerable<(string Name, TcpOptions Tcp, bool Skip)> Ways()
    {
        bool noZc = !TestServer.KernelAtLeast(6, 0);
        yield return ("the slab, grown", new TcpOptions { WriteSlabSize = 4096, PoolMax = 64 }, false);
        yield return ("segments", new TcpOptions { WriteSlabSize = 4096, PoolMax = 64, WriteOverflow = WriteOverflowStrategy.Segmented }, false);
        yield return ("zero-copy", new TcpOptions { WriteSlabSize = 4096, PoolMax = 64, ZeroCopySend = true }, noZc);
        yield return ("short sends", new TcpOptions { WriteSlabSize = 4096, PoolMax = 64, SendWaitAll = false }, false);
        yield return ("segments, short sends",
            new TcpOptions { WriteSlabSize = 4096, PoolMax = 64, WriteOverflow = WriteOverflowStrategy.Segmented, SendWaitAll = false }, false);
        yield return ("zero-copy, short sends", new TcpOptions { WriteSlabSize = 4096, PoolMax = 64, ZeroCopySend = true, SendWaitAll = false }, noZc);
    }

    private static void RegisterInTransit(Runner runner)
    {
        foreach ((string name, TcpOptions tcp, bool skip) in Ways())
        {
            bool segmented = tcp.WriteOverflow == WriteOverflowStrategy.Segmented;

            runner.Test($"move send: a flush asked for in transit is sent whole by the reactor it comes to, and so is the next ({name})", () =>
            {
                const int Size = 96 * 1024;   // past the slab: it grows, or spills into segments
                using var fleet = new MoveFleet(2, ReadOnly, MoveFleet.Shared(tcp));
                (Socket client, TcpConnection conn) = fleet.Connect();
                byte[] first = Pattern(Size, 1);
                Task<int> said;
                using (InTransit(conn, fleet.B))
                {
                    said = Task.Run(async () =>
                    {
                        conn.Write(first);
                        await conn.FlushAsync();
                        return Reactor.Current?.ShardIndex ?? -1;
                    });
                    Assert.True(SpinWait.SpinUntil(() => ArmedOf(conn) == 1, 5_000), "the flush was never armed");
                    Assert.True(VectoredOf(conn) == segmented, $"vectored {VectoredOf(conn)}: a spilled flush goes by SENDMSG, and only that one");
                    Thread.Sleep(20);
                    Assert.True(ArmedOf(conn) == 1, "the flush was taken while its connection was in no reactor's table");
                }
                AssertReceived(client, first);
                Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
                Assert.Equal(1, said.Result);   // by the reactor that sent it
                Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));

                byte[] next = Pattern(Size, 2);
                Task again = Task.Run(async () =>
                {
                    conn.Write(next);
                    await conn.FlushAsync();
                });
                AssertReceived(client, next);
                Assert.True(again.Wait(5_000), "whoever waits for the next flush was never told");
                Assert.Equal(1L, fleet.B.ConnectionsTaken);
            }, skip);

            // The taker's send stays in flight, in one SEND or SENDMSG or in short ones that move on through the slab or the
            // iovec (AdvanceIov), while the connection is given on: the send ends on the second reactor, the connection goes to
            // the third (FinishSend's hand-over), and whoever waits for the flush is told there.
            runner.Test($"move send: a big flush asked for in transit, to a client not reading, sent by the reactor it comes to while it is given on, arrives whole and is told on the third ({name})", () =>
            {
                const int Big = 8 << 20;   // more than both sockets hold
                using var fleet = new MoveFleet(3, ReadOnly, MoveFleet.Shared(tcp));
                (Socket client, TcpConnection conn) = fleet.Connect();
                byte[] bytes = Pattern(Big, 3);
                Task<int> said;
                using (InTransit(conn, fleet.B))
                {
                    said = Task.Run(async () =>
                    {
                        conn.Write(bytes);
                        await conn.FlushAsync();
                        return Reactor.Current?.ShardIndex ?? -1;
                    });
                    Assert.True(SpinWait.SpinUntil(() => ArmedOf(conn) == 1, 5_000), "the flush was never armed");
                }
                Assert.True(SpinWait.SpinUntil(() => ArmedOf(conn) == 2, 5_000), "the reactor it came to never took the flush");
                Assert.True(Moves.Begin(conn, fleet.Reactors[2], patient: true), "the next move was refused");
                Moves.WaitFor(conn, Moves.Waiting);
                Thread.Sleep(20);
                Assert.True(Moves.StateOf(conn) == Moves.Waiting && Moves.FlushOutstandingOf(conn),
                    $"it went, or the send ended, with the client not reading: {Moves.Describe(conn)}");

                AssertReceived(client, bytes);
                Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
                Assert.Equal(2, said.Result);
                Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.Reactors[2]), 5_000), Moves.Describe(conn));

                Task again = Task.Run(async () =>
                {
                    conn.Write("next"u8);
                    await conn.FlushAsync();
                });
                Assert.Equal("next", MoveFleet.Receive(client, 4));
                Assert.True(again.Wait(5_000), "whoever waits for the next flush was never told");
            }, skip);
        }
    }

    // A flush that reads where to queue itself half-way through an arrival - the reactor it left, with the slot and tag the
    // new one gave it - queues an entry that can name another live connection of the old reactor. Here a thread throws such
    // entries at a reactor all the time, naming each of its connections, while other threads flush those connections: an
    // entry may send a flush that is armed, which is whole, and nothing else. Segments, so that a flush has an iovec to be
    // whole in; with the arm before the flush is written (as before 6f8fdb24) an entry takes it half-written.
    private static void RegisterStrays(Runner runner)
    {
        runner.Test("move send: queue entries naming live connections of a reactor, as one read half-way through an arrival can, send only those connections' whole flushes", () =>
        {
            using var fleet = new MoveFleet(2, ReadOnly,
                MoveFleet.Shared(new TcpOptions { WriteSlabSize = 1024, PoolMax = 64, WriteOverflow = WriteOverflowStrategy.Segmented }));
            (Socket Client, TcpConnection Conn)[] all = Enumerable.Range(0, 8).Select(_ => fleet.Connect(fleet.A)).ToArray();
            var names = new (int Slot, int Tag)[all.Length];
            Moves.On(fleet.A, () =>
            {
                for (int i = 0; i < all.Length; i++)
                {
                    names[i] = (Moves.SlotOf(all[i].Conn), Moves.TagGenOf(all[i].Conn));
                }
            });

            bool over = false;
            long strays = 0;
            // In bursts, so that the reactor takes them in runs, as it does a queue, and still gets to its completions between.
            var thrower = new Thread(() =>
            {
                var random = new Random(7);
                while (!Volatile.Read(ref over))
                {
                    for (int k = 0; k < 32; k++)
                    {
                        (int slot, int tag) = names[random.Next(names.Length)];
                        EnqueueFlush(fleet.A, slot, tag);
                    }
                    strays += 32;
                    long until = System.Diagnostics.Stopwatch.GetTimestamp() + (System.Diagnostics.Stopwatch.Frequency / 100_000);   // 10 µs
                    while (System.Diagnostics.Stopwatch.GetTimestamp() < until)
                    {
                        Thread.SpinWait(8);
                    }
                }
            }) { IsBackground = true, Name = "test-strays" };
            thrower.Start();

            int lost = 0, wrong = 0, threw = 0;
            long pushed = 0;
            string firstThrow = "";
            Task[] pushing = all.Select((pair, id) => Task.Run(async () =>
            {
                var random = new Random(id);
                for (int i = 0; i < 300; i++)
                {
                    string text = $"<{id}:{i}:" + new string((char)('a' + (i % 26)), random.Next(0, 3000)) + ">";
                    byte[] bytes = Encoding.ASCII.GetBytes(text);
                    try
                    {
                        Task flush = Task.Run(async () =>
                        {
                            pair.Conn.Write(bytes);
                            await pair.Conn.FlushAsync();
                        });
                        if (await Task.WhenAny(flush, Task.Delay(3_000)) != flush)
                        {
                            Interlocked.Increment(ref lost);
                            return;
                        }
                        await flush;
                    }
                    catch (Exception e)
                    {
                        if (Interlocked.Increment(ref threw) == 1)
                        {
                            firstThrow = e.Message;
                        }
                        return;
                    }
                    string got;
                    try
                    {
                        got = MoveFleet.Receive(pair.Client, bytes.Length);
                    }
                    catch (Exception e)
                    {
                        got = e.Message;
                    }
                    if (got != text)
                    {
                        Interlocked.Increment(ref wrong);
                        Console.WriteLine($"   wrong: sent {text[..Math.Min(30, text.Length)]}.. got {got[..Math.Min(60, got.Length)]}");
                        return;
                    }
                    Interlocked.Increment(ref pushed);
                }
            })).ToArray();
            bool ended = Task.WaitAll(pushing, 100_000);
            Volatile.Write(ref over, true);
            thrower.Join();
            Console.WriteLine($"   {pushed} pushed, {strays} stray entries, {lost} lost, {wrong} wrong, {threw} threw {firstThrow}");
            Assert.True(ended, "hang");
            Assert.True(lost + wrong + threw == 0, $"{lost} lost, {wrong} wrong, {threw} threw ({firstThrow}), of {pushed}");
            Assert.True(strays > 10_000, $"only {strays} stray entries");
        });
    }

    // MoveFlushTests' "whoever takes an armed flush finds it whole", for a flush that spilled: what it is sent from - the
    // SENDMSG flag, and every iovec entry - is the flush's, wherever the thread that takes it runs.
    private static unsafe void RegisterWhole(Runner runner)
    {
        runner.Test("move send: whoever takes an armed flush that spilled finds its iovec whole", () =>
        {
            const int Slab = 64;
            var reactor = new Reactor(0, new ServerConfig { ReactorCount = 2, Tcp = new TcpOptions { WriteOverflow = WriteOverflowStrategy.Segmented }, Udp = null });
            var conn = new TcpConnection(reactor, -1, Slab, 8, WriteOverflowStrategy.Segmented);
            RefsOf(conn) = 2;
            long taken = 0, spilled = 0;
            string? wrong = null;
            int expected = 0;
            bool over = false;
            var taker = new Thread(() =>
            {
                while (!Volatile.Read(ref over))
                {
                    if (ClaimOf(conn))
                    {
                        int want = Volatile.Read(ref expected);
                        int inFlight = InFlightOf(conn);
                        bool vectored = VectoredOf(conn);
                        long sum = 0;
                        int entries = 0;
                        if (vectored)
                        {
                            Native.msghdr* msg = MsgOf(conn);
                            entries = (int)msg->msg_iovlen;
                            for (int i = 0; i < entries; i++)
                            {
                                sum += (long)msg->msg_iov[i].iov_len;
                            }
                            spilled++;
                        }
                        if (inFlight != want || vectored != (want > Slab) || (vectored && (sum != want || entries != 1 + OvCountOf(conn))))
                        {
                            wrong ??= $"flush {taken} of {want} bytes: {inFlight} in flight, vectored {vectored}, {entries} iovec entries of {sum} bytes";
                        }
                        taken++;
                        CompleteFlushOf(conn);
                    }
                }
            }) { IsBackground = true, Name = "test-taker" };
            taker.Start();
            ThreadOf(reactor) = Environment.CurrentManagedThreadId;   // its own queue entries go nowhere: the taker is all
            var random = new Random(3);
            for (int i = 0; i < 200_000 && wrong is null; i++)
            {
                int n = random.Next(1, 400);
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
            Volatile.Write(ref over, true);
            taker.Join();
            Assert.True(wrong is null, wrong ?? "");
            Assert.True(spilled > 1_000, $"only {spilled} of {taken} flushes spilled");
        });
    }

    // A send that ends while its move waits for it hands the connection over with its waiter not told yet (FinishSend), and
    // the reactor it goes to tells it (Adopt). One that is stopping by then, having said it would take it, closes it as it
    // takes it: the waiter is still told, on that reactor, and nothing of the connection is left.
    private static void RegisterStoppingTaker(Runner runner)
    {
        runner.Test("move send: a send that ends as its connection is handed to a reactor that has begun to stop: its waiter is told there, and the connection ends", () =>
        {
            const int Big = 8 << 20;
            var flushing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var flushed = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            var ended = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var closing = new ManualResetEventSlim();
            using var given = new ManualResetEventSlim();
            using var fleet = new MoveFleet(2, async conn =>
            {
                try
                {
                    string got = await MoveFleet.ReadText(conn);
                    if (got != "go")
                    {
                        for (; got.Length > 0; got = await MoveFleet.ReadText(conn))   // another client: told what it said
                        {
                            conn.Write(Encoding.ASCII.GetBytes($"{Reactor.Current!.ShardIndex}{got}"));
                            await conn.FlushAsync();
                        }
                        return;
                    }
                    ValueTask<RecvSnapshot> read = conn.ReadAsync();   // waits beside the flush
                    conn.Write(new byte[Big]);
                    ValueTask flush = conn.FlushAsync();
                    flushing.SetResult();
                    await flush;
                    flushed.SetResult(Reactor.Current?.ShardIndex ?? -1);
                    ended.SetResult((await read).IsClosed);
                }
                finally
                {
                    conn.DecRef();
                }
            }, null, (i, reactor) =>
            {
                if (i == 1)
                {
                    reactor.AddStopper(() =>   // the first thing a stop does
                    {
                        StopRequestedOf(reactor) = false;   // as it was when the giver asked
                        closing.Set();
                        given.Wait(10_000);
                        StopRequestedOf(reactor) = true;
                    });
                }
            });
            (Socket client, TcpConnection conn) = fleet.Connect();
            client.Send("go"u8);
            Assert.True(flushing.Task.Wait(5_000), "the handler never flushed");
            Assert.True(Moves.Begin(conn, fleet.B, patient: true), "the move was refused");
            Moves.WaitFor(conn, Moves.Waiting);
            fleet.B.Stop();
            Assert.True(closing.Wait(5_000), "the stop never began");

            var buffer = new byte[64 * 1024];
            for (int got = 0; got < Big;)
            {
                int n = client.Receive(buffer);
                Assert.True(n > 0, $"closed after {got} bytes");
                got += n;
            }
            Moves.WaitFor(conn, Moves.Given);
            Assert.True(Moves.FlushOutstandingOf(conn), "the flush's waiter was told before the hand-over, so this proves nothing");
            given.Set();

            Assert.True(flushed.Task.Wait(5_000), "whoever waits for the flush was never told");
            Assert.Equal(1, flushed.Task.Result);
            Assert.True(ended.Task.Wait(5_000), "the handler never heard of the end");
            Assert.True(ended.Task.Result, "the read found the connection open");
            AssertClosed(client);
            Assert.True(fleet.Threads[1].Join(5_000), "the stop never ended");
            Assert.Equal(0, Moves.LiveOn(fleet.B));
            (Socket next, TcpConnection _) = fleet.Connect(fleet.A);
            Assert.Equal("0alive", MoveFleet.Exchange(next, "alive"));
        });
    }

    // ReadFileAsync submits its read on the reactor the connection is on as the calling thread sees it, and resumes inline
    // where that read completes. Asked for on another thread while the connection is between two reactors, that is the
    // one it left: the code after it runs on a reactor that is no longer the connection's (Reactor.Current is that one).
    // A pipe, so that the read completes only once the caller waits for it, and resumes where it completed.
    private static void RegisterFileReads(Runner runner)
    {
        runner.Test("move send: a file read asked for while its connection is between two reactors resumes on the reactor it left, lands whole, and the flush after it is sent by the reactor it comes to", () =>
        {
            using var pipe = new System.IO.Pipes.AnonymousPipeServerStream(System.IO.Pipes.PipeDirection.Out, HandleInheritability.None);
            int fd = (int)pipe.ClientSafePipeHandle.DangerousGetHandle();
            using var fleet = new MoveFleet(2, ReadOnly);
            (Socket client, TcpConnection conn) = fleet.Connect();
            int resumedOn = -2;
            Task done;
            using (InTransit(conn, fleet.B))
            {
                done = Task.Run(async () =>
                {
                    int n = await conn.ReadFileAsync(fd, 16, 0);
                    resumedOn = Reactor.Current?.ShardIndex ?? -1;
                    conn.AdvanceWrite(n);
                    await conn.FlushAsync();
                });
                Assert.True(SpinWait.SpinUntil(() => FileReadInFlightOf(FileReadOf(conn)), 5_000), "the file read was never asked for");
                Thread.Sleep(20);
                pipe.Write("0123456789abcdef"u8);
                Assert.True(SpinWait.SpinUntil(() => ArmedOf(conn) == 1, 5_000), "the flush after the read was never armed");
            }
            Assert.Equal("0123456789abcdef", MoveFleet.Receive(client, 16));
            Assert.True(done.Wait(5_000), "whoever waits for the flush was never told");
            Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));
            Assert.Equal(0, resumedOn);   // the giver's thread, with the connection the taker's
        });

        // Its giver stopping, a file read asked for in transit throws (ObjectDisposedException, from the giver's ring) having
        // marked the connection's one file-read slot taken (RingOpSource.Prepare), and nothing gives that back: the
        // connection, served on by the taker, refuses every file read and never moves again, and so does every later
        // connection its pooled object serves there. Without moves a stopping reactor's connections all end with it.
        runner.Test("move send: a file read asked for in transit, as its giver stops, leaves the connection and its object's next life able to read files", () =>
        {
            using var file = new TempFile("0123456789abcdef");
            using var fleet = new MoveFleet(2, ReadOnly);
            (Socket client, TcpConnection conn) = fleet.Connect();
            using (InTransit(conn, fleet.B))
            {
                fleet.A.Stop();
                try
                {
                    conn.ReadFileAsync(file.Fd, 16, 0).AsTask().Wait(5_000);
                }
                catch (ObjectDisposedException)
                {
                    // the giver's ring takes nothing more
                }
            }
            Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));

            Assert.Equal(16, ReadFileOnItsReactor(conn, file.Fd));

            client.Dispose();
            MoveFleet.AwaitLive(fleet.B, 0);   // its object is in the taker's pool
            (Socket _, TcpConnection again) = fleet.Connect(fleet.B);
            Assert.True(ReferenceEquals(again, conn), "the next connection the taker accepted is another object, so this proves nothing");
            Assert.Equal(16, ReadFileOnItsReactor(again, file.Fd));
        });
    }

    private static int ReadFileOnItsReactor(TcpConnection conn, int fd)
    {
        Task<int> read = Task.Run(async () =>
        {
            await MoveFleet.Home(conn);
            int n = await conn.ReadFileAsync(fd, 16, 0);
            conn.AdvanceWrite(0);   // nothing of it is sent
            return n;
        });
        try
        {
            Assert.True(read.Wait(5_000), "the file read never ended");
        }
        catch (AggregateException e) when (e.InnerException is { } inner)
        {
            throw new Exception(inner.Message, inner);
        }
        return read.Result;
    }

    private sealed class TempFile : IDisposable
    {
        private readonly string _path = Path.Combine(Path.GetTempPath(), $"ioxide-move-send-{Guid.NewGuid():N}");
        private readonly Microsoft.Win32.SafeHandles.SafeFileHandle _handle;

        public TempFile(string text)
        {
            File.WriteAllText(_path, text);
            _handle = File.OpenHandle(_path, FileMode.Open, FileAccess.Read);
        }

        public int Fd => (int)_handle.DangerousGetHandle();

        public void Dispose()
        {
            _handle.Dispose();
            File.Delete(_path);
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

    private static byte[] Pattern(int length, int seed)
    {
        var bytes = new byte[length];
        for (int i = 0; i < length; i++)
        {
            bytes[i] = (byte)((i * 31) + (i >> 11) + (seed * 101));
        }
        return bytes;
    }

    private static void AssertReceived(Socket client, byte[] bytes)
    {
        var buffer = new byte[64 * 1024];
        for (int got = 0; got < bytes.Length;)
        {
            int n = client.Receive(buffer, 0, Math.Min(buffer.Length, bytes.Length - got), SocketFlags.None);
            Assert.True(n > 0, $"closed after {got} of {bytes.Length} bytes");
            Assert.True(buffer.AsSpan(0, n).SequenceEqual(bytes.AsSpan(got, n)), $"wrong bytes at {got}");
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

    // Waits in reads, and leaves the writing to others.
    private static async Task ReadOnly(TcpConnection conn)
    {
        try
        {
            while ((await MoveFleet.ReadText(conn)).Length > 0)
            {
            }
        }
        finally
        {
            conn.DecRef();
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushArmed")]
    private static extern ref int ArmedOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushVectored")]
    private static extern ref bool VectoredOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ovCount")]
    private static extern ref int OvCountOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_MsgHdr")]
    private static extern unsafe Native.msghdr* MsgOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_refs")]
    private static extern ref int RefsOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "WriteInFlight")]
    private static extern ref int InFlightOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "TryClaimFlush")]
    private static extern bool ClaimOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "CompleteFlush")]
    private static extern void CompleteFlushOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "EnqueueFlush")]
    private static extern void EnqueueFlush(Reactor reactor, int slot, int gen);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_reactorThreadId")]
    private static extern ref int ThreadOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_stopRequested")]
    private static extern ref bool StopRequestedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_fileRead")]
    private static extern ref RingOpSource FileReadOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_InFlight")]
    private static extern bool FileReadInFlightOf(RingOpSource source);
}
