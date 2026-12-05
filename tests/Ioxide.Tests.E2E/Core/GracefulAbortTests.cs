using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpConnection.Abort()"/> ends a connection for its handler at once, and finishes its socket as a let-go
/// connection is: what was flushed goes out, then the FIN, and what the peer sends meanwhile is dropped. A send still out
/// when the abort lands is not cut, nor is one under <see cref="TcpOptions.ZeroCopySend"/>, and the peer's last bytes, still
/// unread in the socket when the abort lands, don't turn its end into a reset.
/// </summary>
internal static class GracefulAbortTests
{
    private const int Body = 8 * 1024 * 1024;

    public static void Register(Runner runner)
    {
        foreach (bool zeroCopy in new[] { false, true })
        {
            string send = zeroCopy ? "a zero-copy flush" : "a flush";
            runner.Test($"abort: {send} still going out to a slow reader, then Abort: the handler's flush ends at once, and the client gets every byte, then the FIN", () =>
                AbortMidFlush(zeroCopy));
        }

        foreach (bool ownRings in new[] { false, true })
        {
            string mode = ownRings ? "ring per connection" : "shared ring";
            runner.Test($"abort ({mode}): the client's last bytes still unread in the socket, then Abort: the client gets every byte, then the FIN", () =>
                AbortWithBytesUnread(ownRings), skip: ownRings && !TestServer.KernelAtLeast(6, 12));
        }
    }

    // 8 MiB flushed to a client that reads 64 KiB every 5 ms: the abort comes once it has read 1 MiB, with most of the body
    // still the kernel's or still in the send. The handler's flush ends at once; the client reads on to the end.
    private static void AbortMidFlush(bool zeroCopy)
    {
        byte[] body = Pattern(Body);
        var flushing = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var flushEnded = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async conn =>
        {
            if (!await AnyByte(conn))
            {
                return;   // the harness's listen probe
            }

            conn.Write(body);
            ValueTask flush = conn.FlushAsync();
            flushing.TrySetResult(conn);
            await flush;
            flushEnded.TrySetResult(Stopwatch.GetTimestamp());
        }, new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 256 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = 0, SendTimeoutMs = 0, ZeroCopySend = zeroCopy },
        }).Port;

        using Socket client = Connect(port);
        client.Send("go"u8);
        Assert.True(flushing.Task.Wait(5_000), "the handler never flushed");
        TcpConnection conn = flushing.Task.Result;

        var got = new MemoryStream(Body);
        var buffer = new byte[64 * 1024];
        long aborted = 0;
        string end = "the FIN";
        try
        {
            while (true)
            {
                if (aborted == 0 && got.Length >= 1024 * 1024)
                {
                    Assert.True(!flushEnded.Task.IsCompleted, "the flush was over before the abort, so this proves nothing");
                    conn.Abort();
                    aborted = Stopwatch.GetTimestamp();
                }

                int n = client.Receive(buffer);
                if (n == 0)
                {
                    break;
                }
                got.Write(buffer, 0, n);
                Assert.True(got.Length <= Body, $"{got.Length} bytes, past the {Body} sent");
                Thread.Sleep(5);
            }
        }
        catch (SocketException e)
        {
            end = $"{e.SocketErrorCode}";
        }

        Assert.True(aborted != 0, "the client never got 1 MiB, so the abort never came");
        Assert.True(flushEnded.Task.Wait(2_000), "the handler's flush was still waiting 2 s after the abort");
        double flushEndedAfter = Stopwatch.GetElapsedTime(aborted, flushEnded.Task.Result).TotalMilliseconds;
        Assert.True(flushEndedAfter < 500, $"the handler's flush ended {flushEndedAfter:F0} ms after the abort, with the send");
        Assert.True(got.Length == Body && end == "the FIN", $"the client got {got.Length} of {Body} bytes, then {end}");
        Assert.True(got.GetBuffer().AsSpan(0, Body).SequenceEqual(body), "every byte arrived before the FIN, but not intact");
    }

    // A raw handler flushes 512 KiB to a client whose 64 KiB receive buffer it can't all go in, and blocks the reactor until
    // the client has sent 4 bytes more, which stay in the socket, then aborts. (The probe of the review of #731.)
    private static void AbortWithBytesUnread(bool ownRings)
    {
        const int Answer = 512 * 1024;
        using var flushed = new ManualResetEventSlim();
        using var sent = new ManualResetEventSlim();
        var config = new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 64 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        };
        if (ownRings)
        {
            config = config with { Incremental = new IncrementalOptions { MaxConnections = 8 } };
        }

        int port = TestServer.StartConfigured(async conn =>
        {
            if (!await AnyByte(conn))
            {
                return;
            }

            conn.Write(new byte[Answer]);
            await conn.FlushAsync();
            flushed.Set();
            sent.Wait(3_000);   // the reactor is busy: what the client sends now stays in the socket
            Thread.Sleep(30);
            conn.Abort();
            while (true)
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
                {
                    if (item.HasBuffer)
                    {
                        conn.ReturnBuffer(in item);
                    }
                }
                if (snapshot.IsClosed)
                {
                    return;
                }
            }
        }, config).Port;

        using Socket client = Connect(port);
        client.Send("go"u8);
        Assert.True(flushed.Wait(5_000), "the flush never completed");
        client.Send("more"u8);
        sent.Set();
        Thread.Sleep(300);   // the abort lands before the client reads anything

        long total = 0;
        var buffer = new byte[64 * 1024];
        string end = "the FIN";
        try
        {
            for (int n; (n = client.Receive(buffer)) > 0;)
            {
                total += n;
            }
        }
        catch (SocketException e)
        {
            end = $"{e.SocketErrorCode}";
        }

        Assert.True(total == Answer && end == "the FIN", $"the client got {total} of {Answer} bytes, then {end}");
    }

    // True for a delivery with bytes in it; false for the harness's listen probe, which connects and closes.
    private static async Task<bool> AnyByte(TcpConnection conn)
    {
        while (true)
        {
            RecvSnapshot snapshot = await conn.ReadAsync();
            bool any = false;
            while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
            {
                any |= item.Len > 0;
                if (item.HasBuffer)
                {
                    conn.ReturnBuffer(in item);
                }
            }

            if (any || snapshot.IsClosed)
            {
                return any;
            }
        }
    }

    private static Socket Connect(int port)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
            ReceiveBufferSize = 64 * 1024,
            ReceiveTimeout = 10_000,
        };
        socket.Connect(IPAddress.Loopback, port);
        return socket;
    }

    // Byte i of a body: a hash of its position, so a byte lost, repeated or moved shows wherever it falls.
    private static byte[] Pattern(int count)
    {
        var bytes = new byte[count];
        for (int i = 0; i < count; i++)
        {
            bytes[i] = (byte)(((ulong)i * 0x9E3779B97F4A7C15UL) >> 56);
        }
        return bytes;
    }
}
