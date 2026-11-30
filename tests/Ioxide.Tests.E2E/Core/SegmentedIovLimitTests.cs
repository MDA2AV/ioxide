using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A <see cref="WriteOverflowStrategy.Segmented"/> response is flushed with SENDMSG over the slab and every spill
/// segment, and the segments stop doubling at 64 slabs (SpillSegmentTests). The kernel takes at most 1024 iovecs in one
/// msghdr (UIO_MAXIOV), and a flush past about 1019 x 64 slabs - 64 MiB with a 1 KiB slab, 256 MiB with 4 KiB, 1 GiB
/// with the default 16 KiB - used to be one SENDMSG the kernel refused whole: the connection was torn down with nothing
/// sent (#675). It goes as one SENDMSG per 1024 iovecs now, each sending on from where the last stopped, as after a short
/// send, and from an entry that holds a byte.
/// </summary>
/// <remarks>
/// Most of these use a 64-byte slab (Options): the slab, 5 segments of 2 to 32 slabs, 4032 bytes in all, then segments
/// of 4096 bytes. So a response of N iovecs is 4032 + (N - 7) x 4096 bytes and what its last segment holds.
/// </remarks>
internal static class SegmentedIovLimitTests
{
    private const int Slab = 64;
    private const int Body = 64 * 1024 * 1024;

    // 4102 iovecs: five SENDMSGs when each goes whole.
    private const int Spilled = 16 * 1024 * 1024;

    public static void Register(Runner runner)
    {
        // A 1 KiB slab: the slab, 5 segments of 2 to 32 slabs, then 1024 of 64 slabs - 1030 iovecs.
        runner.Test("tcp writer: under Segmented, a response spilled into more segments than one SENDMSG takes still arrives whole", () =>
        {
            Assert.Equal($"handler: flushed, closed False | client: {Body} bytes, as sent", Serve(Body, Options() with { WriteSlabSize = 1024 }));
        });

        // The same bytes with a 4 KiB slab, whose segments reach 256 KiB: 262 iovecs. So it is the count, not the size.
        runner.Test("tcp writer: control: under Segmented, the same response in fewer segments than one SENDMSG takes arrives whole", () =>
        {
            Assert.Equal($"handler: flushed, closed False | client: {Body} bytes, as sent", Serve(Body, Options() with { WriteSlabSize = 4096 }));
        });

        // At the SENDMSGs' edges. 1024 iovecs is one SENDMSG, as on main, where these pass: the kernel's limit counts 1024
        // in. 1025, with a byte in the last, is the least past it; 2048 and 3072 end on the edge of a second and a third
        // SENDMSG, and 2049 and 3073 put a byte past it.
        foreach ((int iovecs, int last) in new[] { (1024, 4096), (1025, 1), (2048, 4096), (2049, 1), (3072, 4096), (3073, 1) })
        {
            foreach ((string name, TcpOptions tcp, _) in Ways().Take(2))
            {
                int size = BytesFor(iovecs, last);
                runner.Test($"tcp writer: under Segmented, a response of exactly {iovecs} iovecs ({size} bytes) arrives whole ({name})", () =>
                {
                    Assert.Equal($"handler: flushed, closed False | client: {size} bytes, as sent", Serve(size, tcp));
                });
            }
        }

        // Each SENDMSG names the next 1024 iovecs from where the last one stopped: at the end of what it named, or anywhere
        // in it after a short send. The small response between goes by plain SEND (or SEND_ZC), and the next spilled one
        // starts its iovec over, in the segments the first one kept.
        foreach ((string name, TcpOptions tcp, bool skip) in Ways())
        {
            runner.Test($"tcp writer: under Segmented, responses spilled into several SENDMSGs' worth of segments arrive whole, one after another on a connection, with a small one between ({name})", () =>
            {
                Assert.Equal($"{Spilled} bytes, as sent | 5 bytes, as sent | {Spilled} bytes, as sent", ServeThree(tcp));
            }, skip);
        }

        // A client that reads nothing, so the send stands still wherever the sockets fill, whatever they hold. With
        // MSG_WAITALL a SENDMSG completes whole, so that is a window's edge; with short sends it is anywhere, and the
        // SENDMSG submitted after the short one names 1024 iovecs, or what is left, from the first entry not sent, that
        // one's rest first. Then the client reads, and it all arrives.
        foreach ((string name, TcpOptions tcp, _) in Ways().Take(2))
        {
            string stops = tcp.SendWaitAll ? "at a window's edge" : "mid-window, and the SENDMSG after names 1024 from there";
            runner.Test($"tcp writer: under Segmented, a flush of 2054 iovecs to a client not reading stops {stops}, then arrives whole ({name})", () =>
            {
                Assert.Equal("ok", Stall(tcp));
            });
        }

        // Spans asked for ever bigger and never written to leave empty segments in the chain, and 1024 in a row made a
        // SENDMSG that named nothing else. It sent 0 bytes, which reads as a failed send, so the flush ended with the
        // connection closed and the rest unsent. With the slab full first that SENDMSG was the second (AdvanceIov); with
        // nothing in the slab, the first (BuildIovec).
        foreach (bool slabFirst in new[] { true, false })
        {
            int size = (slabFirst ? Slab : 0) + 5000;
            string before = slabFirst ? "the slab full before them" : "nothing in the slab";
            runner.Test($"tcp writer: under Segmented, a response behind 1024 empty segments in a row, spans asked for and never written to, arrives whole ({before})", () =>
            {
                Assert.Equal($"handler: flushed, closed False | client: {size} bytes, as sent",
                    Serve(size, Options(), (conn, body) => BehindEmpties(conn, body, slabFirst)));
            });
        }

        // MoveSendTests' "big flush ... while it is given on", past UIO_MAXIOV: the SENDMSGs go on, one after another, on the
        // reactor that has the connection while its move waits for them, and the move goes on once the last is done.
        runner.Test("tcp writer: under Segmented, a flush past UIO_MAXIOV to a client not reading goes on through its SENDMSGs while its connection waits to move, arrives whole, and is told on the reactor it moves to", () =>
        {
            const int Big = 8 << 20;   // 2054 iovecs, and more than both sockets hold
            using var fleet = new MoveFleet(2, ReadOnly, MoveFleet.Shared(Options()));
            (Socket client, TcpConnection conn) = fleet.Connect();
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");

            byte[] bytes = Pattern(Big, 3);
            Task<int> said = Task.Run(async () =>
            {
                conn.Write(bytes);
                await conn.FlushAsync();
                return Reactor.Current?.ShardIndex ?? -1;
            });
            Assert.True(SpinWait.SpinUntil(() => ArmedOf(conn) == 2 || said.IsCompleted, 5_000), "the reactor never took the flush");
            Assert.True(!said.IsCompleted, "the flush was over with the client not reading: its send failed, and the connection was torn down");
            Assert.True(Moves.Begin(conn, fleet.B, patient: true), "the move was refused");
            Moves.WaitFor(conn, Moves.Waiting);
            Thread.Sleep(20);
            Assert.True(Moves.StateOf(conn) == Moves.Waiting && Moves.FlushOutstandingOf(conn),
                $"it went, or the send ended, with the client not reading: {Moves.Describe(conn)}");

            Assert.Equal($"{Big} bytes, as sent", Receive(client, bytes));
            Assert.True(said.Wait(5_000), "whoever waits for the flush was never told");
            Assert.Equal(1, said.Result);   // by the reactor it moved to, once the last SENDMSG was done
            Assert.True(SpinWait.SpinUntil(() => Moves.IsOn(conn, fleet.B), 5_000), Moves.Describe(conn));

            byte[] next = Pattern(Big, 4);
            Task again = Task.Run(async () =>
            {
                conn.Write(next);
                await conn.FlushAsync();
            });
            Assert.Equal($"{Big} bytes, as sent", Receive(client, next));
            Assert.True(again.Wait(5_000), "whoever waits for the next flush was never told");
        });

        // Moves all the time (Moves.Shuffle, every ms over 3 reactors), while connections take responses of 1100 iovecs,
        // round after round: from their handler, and pushed from the pool at connections whose handler only reads, where a
        // move that waits for the SENDMSGs goes once the last is done and the flush is told on the reactor it goes to.
        foreach ((string name, TcpOptions tcp, _) in Ways().Take(2))
        {
            runner.Test($"tcp writer: under Segmented, responses past UIO_MAXIOV on connections moved all the time arrive whole, round after round ({name})", () =>
            {
                Assert.Equal("ok", Shuffled(tcp, name));
            });

            runner.Test($"tcp writer: under Segmented, responses past UIO_MAXIOV pushed from the pool at connections moved all the time, whose handler only reads, arrive whole and are told ({name})", () =>
            {
                Assert.Equal("ok", Pushed(tcp, name));
            });
        }
    }

    // Every way a spilled flush is sent: whole SENDMSGs (MSG_WAITALL), short ones, and between zero-copy SENDs.
    private static IEnumerable<(string Name, TcpOptions Tcp, bool Skip)> Ways()
    {
        yield return ("MSG_WAITALL", Options(), false);
        yield return ("short sends", Options() with { SendWaitAll = false }, false);
        yield return ("zero-copy", Options() with { ZeroCopySend = true }, !TestServer.KernelAtLeast(6, 0));
    }

    private static TcpOptions Options() => new()
    {
        WriteSlabSize = Slab, PoolMax = 64, RecvQueueEntries = 64, WriteOverflow = WriteOverflowStrategy.Segmented,
    };

    // A response of exactly `iovecs` iovecs with the 64-byte slab, the last holding `last` bytes (1 to 4096).
    private static int BytesFor(int iovecs, int last) => (63 * Slab) + ((iovecs - 7) * 4096) + last;

    // What the first `entries` iovecs of such a response hold.
    private static long BytesOfEntries(int entries) => entries <= 6 ? ((1L << entries) - 1) * Slab : (63L * Slab) + ((entries - 6) * 4096L);

    // One response of `size` bytes, flushed once - written in one call, or by `write` - and what each side saw of it.
    private static string Serve(int size, TcpOptions tcp, Action<TcpConnection, byte[]>? write = null)
    {
        byte[] body = Pattern(size);
        var flushed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            try
            {
                if (!await Asked(conn))
                {
                    return;   // the harness's listen probe
                }

                if (write is null)
                {
                    conn.Write(body);
                }
                else
                {
                    write(conn, body);
                }
                await conn.FlushAsync();
                flushed.TrySetResult($"flushed, closed {conn.IsClosed}");
            }
            catch (Exception e)
            {
                flushed.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                conn.DecRef();
            }
        }, new ServerConfig { RecvBufferSize = 4096, RecvSlots = 64, Tcp = tcp }).Port;

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 20_000 };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);

        byte[] received = new byte[size + 1];
        int got = 0;
        string end;
        try
        {
            int n;
            while ((n = client.Receive(received, got, received.Length - got, SocketFlags.None)) > 0)
            {
                got += n;
            }
            end = "";
        }
        catch (SocketException e)
        {
            end = $", then {e.SocketErrorCode}";
        }

        Assert.True(flushed.Task.Wait(20_000), "the handler never finished its flush");
        int same = received.AsSpan(0, got).CommonPrefixLength(body);
        string seen = got == size && same == size ? $"{got} bytes, as sent" : $"{got} bytes, the first {same} as sent{end}";
        return $"handler: {flushed.Task.Result} | client: {seen}";
    }

    // Writes `body` behind 1025 spans each asked bigger than the last segment and never written to, which seal 1024 empty
    // segments in a row; with `slabFirst`, its first 64 bytes fill the slab before them.
    private static void BehindEmpties(TcpConnection conn, byte[] body, bool slabFirst)
    {
        int head = slabFirst ? Slab : 0;
        conn.Write(body.AsSpan(0, head));
        for (int i = 0; i <= 1024; i++)
        {
            conn.GetSpan(4096 + i);
        }
        conn.Write(body.AsSpan(head));
    }

    // Three responses on one connection, each asked for once the last has arrived: spilled, small, spilled again. What the
    // client saw of each, or what the handler threw.
    private static string ServeThree(TcpOptions tcp)
    {
        byte[][] responses = [Pattern(Spilled, 1), "hello"u8.ToArray(), Pattern(Spilled, 2)];
        var threw = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            try
            {
                foreach (byte[] response in responses)
                {
                    if (!await Asked(conn))
                    {
                        return;   // the harness's listen probe, or the client gone
                    }

                    conn.Write(response);
                    await conn.FlushAsync();
                }
            }
            catch (Exception e)
            {
                threw.TrySetResult($"the handler threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                conn.DecRef();
            }
        }, new ServerConfig { RecvBufferSize = 4096, RecvSlots = 64, Tcp = tcp }).Port;

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 20_000 };
        client.Connect(IPAddress.Loopback, port);
        var seen = new List<string>();
        foreach (byte[] response in responses)
        {
            client.Send("?"u8);
            seen.Add(Receive(client, response));
            if (!seen[^1].EndsWith(", as sent", StringComparison.Ordinal))
            {
                break;   // nothing more to ask of a connection that lost a response
            }
        }

        return threw.Task.IsCompleted ? threw.Task.Result : string.Join(" | ", seen);
    }

    // 8 MiB, 2054 iovecs, to a client that reads nothing until the send has stood still for 200 ms; then where it stopped
    // and what the msghdr names next, and then all of it read.
    private static string Stall(TcpOptions tcp)
    {
        const int Iovecs = 2054;
        int size = BytesFor(Iovecs, 64);
        byte[] body = Pattern(size, 11);
        var connection = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var flushed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            try
            {
                if (!await Asked(conn))
                {
                    return;
                }
                connection.TrySetResult(conn);
                conn.Write(body);
                await conn.FlushAsync();
                flushed.TrySetResult($"flushed, closed {conn.IsClosed}");
            }
            catch (Exception e)
            {
                flushed.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                conn.DecRef();
            }
        }, new ServerConfig { RecvBufferSize = 4096, RecvSlots = 64, Tcp = tcp }).Port;

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 20_000 };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);
        Assert.True(connection.Task.Wait(5_000), "the handler never got the ask");
        TcpConnection c = connection.Task.Result;
        Assert.True(SpinWait.SpinUntil(() => ArmedOf(c) == 2 || flushed.Task.IsCompleted, 5_000), "the reactor never took the flush");

        // Until the send stands still: the sockets are full, and the SENDMSG in flight waits for room.
        int head = -1;
        long still = Environment.TickCount64;
        long deadline = Environment.TickCount64 + 10_000;
        while (Environment.TickCount64 - still < 200)
        {
            Assert.True(Environment.TickCount64 < deadline, "the send never stood still");
            int now = Volatile.Read(ref WriteHeadOf(c));
            if (now != head)
            {
                head = now;
                still = Environment.TickCount64;
            }
            Thread.Sleep(5);
        }
        Assert.True(!flushed.Task.IsCompleted, $"the flush ended with the client not reading: {(flushed.Task.IsCompleted ? flushed.Task.Result : "")}");

        (int index, long start, int named, long firstLen) = MsgState(c);
        string where = $"head {head}, entry {index}, msghdr {start}+{named}, its first entry {firstLen} bytes";
        Assert.True(head >= 0 && head < size, $"all was sent: {where}");
        Assert.True(start == index, $"the msghdr doesn't start at the first entry not sent: {where}");
        Assert.True(named == Math.Min(Iovecs - index, 1024), $"the msghdr names {named}, not min({Iovecs} - {index}, 1024): {where}");
        if (tcp.SendWaitAll)
        {
            // Whole SENDMSGs: it waits in one, at the edge of the window it named.
            long[] edges = [0, BytesOfEntries(1024), BytesOfEntries(2048)];
            Assert.True(Array.IndexOf(edges, (long)head) >= 0, $"with MSG_WAITALL the send stood still mid-window: {where}");
            Assert.True(index == Array.IndexOf(edges, (long)head) * 1024, $"the msghdr isn't at the window the send stood still at: {where}");
        }
        else
        {
            // A short send: it ended inside an entry, whose rest the msghdr names first, or on an entry's edge that is no
            // window's.
            Assert.True(head > 0, $"nothing was sent: {where}");
            Assert.True(head > BytesOfEntries(index) ? firstLen == BytesOfEntries(index + 1) - head : head == BytesOfEntries(index),
                $"the first entry named doesn't start where the send stopped: {where}");
            Assert.True(head != BytesOfEntries(1024) && head != BytesOfEntries(2048), $"the send stood still at a window's edge, as a whole SENDMSG would: {where}");
        }
        Console.WriteLine($"   stall ({(tcp.SendWaitAll ? "MSG_WAITALL" : "short sends")}): {where}");

        Assert.Equal($"{size} bytes, as sent", Receive(client, body));
        Assert.True(flushed.Task.Wait(10_000), "the handler never finished its flush");
        Assert.Equal("flushed, closed False", flushed.Task.Result);
        return "ok";
    }

    // 4 clients, 5 rounds each of a response of 1100 iovecs (two SENDMSGs with MSG_WAITALL), flushed by the handler, while
    // the connections are moved all the time.
    private static string Shuffled(TcpOptions tcp, string name)
    {
        const int Clients = 4, Rounds = 5;
        int size = BytesFor(1100, 100);

        using var fleet = new MoveFleet(3, async conn =>
        {
            try
            {
                while (true)
                {
                    string ask = await MoveFleet.ReadText(conn);
                    if (ask.Length == 0)
                    {
                        return;
                    }
                    conn.Write(Pattern(size, int.Parse(ask)));
                    await conn.FlushAsync();
                }
            }
            finally
            {
                conn.DecRef();
            }
        }, MoveFleet.Shared(tcp));

        using var shuffle = new Moves.Shuffle(fleet.Reactors);
        Task<string>[] clients = Enumerable.Range(0, Clients).Select(id => Task.Run(() =>
        {
            using Socket client = Moves.Connect(fleet.Port, 20_000);
            for (int round = 0; round < Rounds; round++)
            {
                int seed = (id * 100) + round + 1;   // never 0, so the ask is never empty
                client.Send(Encoding.ASCII.GetBytes($"{seed}"));
                string seen = Receive(client, Pattern(size, seed));
                if (seen != $"{size} bytes, as sent")
                {
                    return $"client {id}, round {round}: {seen}";
                }
            }
            return "ok";
        })).ToArray();

        Assert.True(Task.WaitAll(clients, 90_000), $"{clients.Count(c => !c.IsCompleted)} clients never finished");
        string[] bad = clients.Select(c => c.Result).Where(r => r != "ok").ToArray();
        Assert.True(bad.Length == 0, string.Join("; ", bad));
        Assert.True(shuffle.Made > 10, $"only {shuffle.Made} moves were made");
        Console.WriteLine($"   shuffle ({name}): {shuffle.Made} moves, {Clients * Rounds} responses of {size} bytes");
        return "ok";
    }

    // 4 connections, 6 rounds each of a response of 1100 iovecs pushed from the pool, while the handlers only read and the
    // connections are moved all the time.
    private static string Pushed(TcpOptions tcp, string name)
    {
        const int Rounds = 6;
        int size = BytesFor(1100, 100);
        using var fleet = new MoveFleet(3, ReadOnly, MoveFleet.Shared(tcp));

        (Socket Client, TcpConnection Conn)[] all = Enumerable.Range(0, 4).Select(i => fleet.Connect(fleet.Reactors[i % 3])).ToArray();
        foreach ((_, TcpConnection conn) in all)
        {
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "a handler never got to wait");
        }

        using var shuffle = new Moves.Shuffle(fleet.Reactors);
        var told = new ConcurrentDictionary<int, int>();
        var results = new string[all.Length];

        // Threads of their own, waiting without await: an await would go on inline on the reactor thread that told the
        // flush, and the blocking Receive after it would then hold that reactor.
        Thread[] pushers = all.Select((pair, id) => new Thread(() =>
        {
            for (int round = 0; round < Rounds; round++)
            {
                byte[] bytes = Pattern(size, (id * 10) + round);
                Task<int> flush = Task.Run(async () =>
                {
                    pair.Conn.Write(bytes);
                    await pair.Conn.FlushAsync();
                    return Reactor.Current?.ShardIndex ?? -1;
                });
                string seen = Receive(pair.Client, bytes);
                if (seen != $"{size} bytes, as sent")
                {
                    results[id] = $"connection {id}, round {round}: {seen}";
                    return;
                }
                if (!flush.Wait(5_000))
                {
                    results[id] = $"connection {id}, round {round}: whoever waits for the flush was never told";
                    return;
                }
                told.AddOrUpdate(flush.Result, 1, (_, n) => n + 1);
            }
            results[id] = "ok";
        }) { IsBackground = true, Name = $"segmented-pusher-{id}" }).ToArray();

        foreach (Thread pusher in pushers)
        {
            pusher.Start();
        }
        foreach (Thread pusher in pushers)
        {
            Assert.True(pusher.Join(90_000), "a pusher never finished");
        }

        string[] bad = results.Where(r => r != "ok").ToArray();
        Assert.True(bad.Length == 0, string.Join("; ", bad));
        Assert.True(shuffle.Made > 10, $"only {shuffle.Made} moves were made");
        Console.WriteLine($"   push ({name}): {shuffle.Made} moves; flushes told on {string.Join(", ", told.OrderBy(kv => kv.Key).Select(kv => $"r{kv.Key} x{kv.Value}"))}");
        return "ok";
    }

    // Reads as many bytes as `expected` holds, or until the peer closes or goes quiet, and says how they compare.
    private static string Receive(Socket client, byte[] expected)
    {
        byte[] received = new byte[expected.Length];
        int got = 0;
        string end = "";
        try
        {
            int n;
            while (got < received.Length && (n = client.Receive(received, got, received.Length - got, SocketFlags.None)) > 0)
            {
                got += n;
            }
        }
        catch (SocketException e)
        {
            end = $", then {e.SocketErrorCode}";
        }

        int same = received.AsSpan(0, got).CommonPrefixLength(expected);
        return got == expected.Length && same == got ? $"{got} bytes, as sent" : $"{got} bytes, the first {same} as sent{end}";
    }

    // Whether the first read brought bytes - the readiness probe's brings none.
    private static async Task<bool> Asked(TcpConnection conn)
    {
        RecvSnapshot snapshot = await conn.ReadAsync();
        bool asked = false;
        while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
        {
            if (item.HasBuffer)
            {
                asked = true;
                conn.ReturnBuffer(in item);
            }
        }
        return asked;
    }

    // Waits in reads, and leaves the writing to the test.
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

    // A pattern that repeats only every 32 MiB, so a part sent twice or out of place shows.
    private static byte[] Pattern(int size, int seed = 0)
    {
        var bytes = new byte[size];
        for (int i = 0; i < size; i++)
        {
            bytes[i] = unchecked((byte)((i * 31 + 7 + seed * 101) ^ (i >> 9) ^ (i >> 17)));
        }
        return bytes;
    }

    // The first entry not sent, where the msghdr starts in the iovec, how many entries it names, and its first one's length.
    private static unsafe (int Index, long Start, int Named, long FirstLen) MsgState(TcpConnection conn)
    {
        Native.msghdr* msg = MsgOf(conn);
        return (SendIovIndexOf(conn), msg->msg_iov - IovOf(conn), (int)msg->msg_iovlen, (long)msg->msg_iov->iov_len);
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushArmed")]
    private static extern ref int ArmedOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "WriteHead")]
    private static extern ref int WriteHeadOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_sendIovIndex")]
    private static extern ref int SendIovIndexOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_msg")]
    private static extern unsafe ref Native.msghdr* MsgOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_iov")]
    private static extern unsafe ref Native.iovec* IovOf(TcpConnection conn);
}
