using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A <see cref="WriteOverflowStrategy.Segmented"/> response is flushed with SENDMSG over the slab and every spill
/// segment, and the segments stop doubling at 64 slabs (SpillSegmentTests). The kernel takes at most 1024 iovecs in one
/// msghdr (UIO_MAXIOV), and a flush past about 1019 x 64 slabs - 64 MiB with a 1 KiB slab, 256 MiB with 4 KiB, 1 GiB
/// with the default 16 KiB - used to be one SENDMSG the kernel refused whole: the connection was torn down with nothing
/// sent (#675). It goes as one SENDMSG per 1024 iovecs now, each sending on from where the last stopped, as after a short
/// send.
/// </summary>
internal static class SegmentedIovLimitTests
{
    private const int Body = 64 * 1024 * 1024;

    // With the 64-byte slab of Options: the slab, 5 segments of 2 to 32 slabs, then 4096 of 64 slabs - 4102 iovecs,
    // five SENDMSGs when each goes whole.
    private const int Spilled = 16 * 1024 * 1024;

    public static void Register(Runner runner)
    {
        // A 1 KiB slab: the slab, 5 segments of 2 to 32 slabs, then 1024 of 64 slabs - 1030 iovecs.
        runner.Test("tcp writer: under Segmented, a response spilled into more segments than one SENDMSG takes still arrives whole", () =>
        {
            Assert.Equal($"handler: flushed, closed False | client: {Body} bytes, as sent", Serve(Body, slab: 1024));
        });

        // The same bytes with a 4 KiB slab, whose segments reach 256 KiB: 262 iovecs. So it is the count, not the size.
        runner.Test("tcp writer: control: under Segmented, the same response in fewer segments than one SENDMSG takes arrives whole", () =>
        {
            Assert.Equal($"handler: flushed, closed False | client: {Body} bytes, as sent", Serve(Body, slab: 4096));
        });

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

        // MoveSendTests' "big flush ... while it is given on", past UIO_MAXIOV: the SENDMSGs go on, one after another, on the
        // reactor that has the connection while its move waits for them, and the move goes on once the last is done.
        runner.Test("tcp writer: under Segmented, a flush past UIO_MAXIOV to a client not reading goes on through its SENDMSGs while its connection waits to move, arrives whole, and is told on the reactor it moves to", () =>
        {
            const int Big = 8 << 20;   // 2054 iovecs with the 64-byte slab, and more than both sockets hold
            using var fleet = new MoveFleet(2, ReadOnly, MoveFleet.Shared(Options() with { PoolMax = 64 }));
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
        WriteSlabSize = 64, PoolMax = 8, RecvQueueEntries = 64, WriteOverflow = WriteOverflowStrategy.Segmented,
    };

    // One response of `size` bytes, written in one call and flushed once, and what each side saw of it.
    private static string Serve(int size, int slab)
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
        }, new ServerConfig
        {
            RecvBufferSize = 4096, RecvSlots = 64,
            Tcp = new TcpOptions { WriteSlabSize = slab, PoolMax = 8, RecvQueueEntries = 64, WriteOverflow = WriteOverflowStrategy.Segmented },
        }).Port;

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

    private static byte[] Pattern(int size, int seed = 0)
    {
        var bytes = new byte[size];
        for (int i = 0; i < size; i++)
        {
            bytes[i] = unchecked((byte)((i * 31 + 7 + seed * 101) ^ (i >> 9)));
        }
        return bytes;
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushArmed")]
    private static extern ref int ArmedOf(TcpConnection conn);
}
