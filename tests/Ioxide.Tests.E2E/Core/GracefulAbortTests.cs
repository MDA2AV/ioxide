using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpConnection.Abort()"/> ends a connection for its handler at once, and finishes its socket as a let-go
/// connection is: what was flushed goes out, then the FIN, and what the peer sends meanwhile is dropped. A send still out
/// when the abort lands is not cut, nor is one under <see cref="TcpOptions.ZeroCopySend"/>, and the peer's last bytes, still
/// unread in the socket when the abort lands, don't turn its end into a reset. All of it holds while the handler still
/// runs: its connection drops what its peer sends and runs its read clock from the FIN, as a let-go one does, and what it
/// writes while the aborted send is out is dropped.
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
            runner.Test($"abort ({mode}): a connection aborted while its handler still runs drops what its client floods it with, and its read clock from the FIN cuts it", () =>
                AbortedWhileRunning(ownRings), skip: ownRings && !TestServer.KernelAtLeast(6, 12));
        }

        runner.Test("abort: what a handler writes and flushes after the abort let its flush go, the aborted send still out, is dropped: no throw, and the client gets exactly what was flushed, then the FIN",
            WritesAfterAbortMidFlush);

        runner.Test("abort: a flush from another thread that raced the abort, armed after it, is not sent: its caller returns at once as closed, and the client gets none of it, then the FIN",
            FlushRacingTheAbort);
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
                    if (flushEnded.Task.IsCompleted)
                    {
                        throw new SkipException("the socket took the whole body before the client read 1 MiB, so no flush was out at the abort");
                    }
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

    // The handler reads the client's first bytes, then waits, reading nothing, while the test aborts the connection and the
    // client floods it. The handler holds the connection the whole time, so it is the abort, not the let-go, that has the
    // reactor drop the flood and run the read clock from the FIN. (The review of #735.)
    private static void AbortedWhileRunning(bool ownRings)
    {
        var started = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var config = new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = 500, SendTimeoutMs = 0 },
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
            started.TrySetResult(conn);
            await gate.Task;   // alive, reading nothing
        }, config).Port;

        using Socket client = Connect(port);
        client.SendTimeout = 1_000;
        client.Send("go"u8);
        Assert.True(started.Task.Wait(5_000), "the handler never started");
        TcpConnection conn = started.Task.Result;
        try
        {
            conn.Abort();
            client.ReceiveTimeout = 3_000;
            Assert.Equal(0, client.Receive(new byte[16]));   // the FIN, at once: nothing was being sent
            long fin = Stopwatch.GetTimestamp();

            var chunk = new byte[4096];
            string end = "still open";
            long sent = 0;
            while (Stopwatch.GetElapsedTime(fin).TotalMilliseconds < 3_000)
            {
                try
                {
                    client.Send(chunk);
                    sent += chunk.Length;
                }
                catch (SocketException e) when (e.SocketErrorCode == SocketError.TimedOut)
                {
                    // the window shut for a moment, the reactor behind on what it drops: send on
                }
                catch (SocketException e)
                {
                    end = $"{e.SocketErrorCode}";
                    break;
                }
            }

            double cutAfter = Stopwatch.GetElapsedTime(fin).TotalMilliseconds;
            Assert.True(!conn.RecvOverflowed, $"the flood overflowed the aborted connection's receive queue: queued, not dropped ({end} after {sent} bytes)");
            Assert.True(end is "ConnectionReset" or "Shutdown" && cutAfter is > 300 and < 2_500,
                $"{end} {cutAfter:F0} ms after the FIN, with {sent} bytes sent");
        }
        finally
        {
            gate.TrySetResult();
        }
    }

    // As AbortMidFlush, and once the abort has let the handler's flush go, it writes 112 KiB more every way there is and
    // flushes them, while the aborted send is still out. (The review of #735.)
    private static void WritesAfterAbortMidFlush()
    {
        byte[] body = Pattern(Body);
        var flushing = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var flushEnded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var after = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async conn =>
        {
            if (!await AnyByte(conn))
            {
                return;
            }

            conn.Write(body);
            ValueTask flush = conn.FlushAsync();
            flushing.TrySetResult(conn);
            await flush;
            flushEnded.TrySetResult();
            bool stillOut = Moves.FlushOutstandingOf(conn);
            try
            {
                byte[] junk = new byte[64 * 1024];
                Array.Fill(junk, (byte)0xEE);
                conn.Write(junk);
                Span<byte> span = conn.GetSpan(32 * 1024);
                span.Slice(0, 32 * 1024).Fill(0xEE);
                conn.Advance(32 * 1024);
                Memory<byte> memory = conn.GetMemory(16 * 1024);
                memory.Span.Slice(0, 16 * 1024).Fill(0xEE);
                conn.Advance(16 * 1024);
                await conn.FlushAsync();
                after.TrySetResult($"wrote while the send was out: {stillOut}");
            }
            catch (Exception e)
            {
                after.TrySetResult($"threw {e.GetType().Name}: {e.Message} (send out: {stillOut})");
            }
        }, new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 256 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        }).Port;

        using Socket client = Connect(port);
        client.Send("go"u8);
        Assert.True(flushing.Task.Wait(5_000), "the handler never flushed");
        TcpConnection conn = flushing.Task.Result;

        var got = new MemoryStream(Body);
        var buffer = new byte[64 * 1024];
        bool aborted = false;
        string end = "the FIN";
        try
        {
            while (true)
            {
                if (!aborted && got.Length >= 1024 * 1024)
                {
                    if (flushEnded.Task.IsCompleted)
                    {
                        throw new SkipException("the socket took the whole body before the client read 1 MiB, so no flush was out at the abort");
                    }
                    conn.Abort();
                    aborted = true;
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

        Assert.True(after.Task.Wait(2_000), "the handler never got past its writes");
        Assert.Equal("wrote while the send was out: True", after.Task.Result);
        Assert.True(got.Length == Body && end == "the FIN", $"the client got {got.Length} of {Body} bytes, then {end}");
        Assert.True(got.GetBuffer().AsSpan(0, Body).SequenceEqual(body), "every byte arrived before the FIN, but not intact");

        // The scratch those writes went to is the connection's, and doesn't outlive it into the pool.
        Assert.True(DiscardOf(conn) is not null, "nothing went to the scratch, so this proves nothing of its reset");
        int life = GenerationOf(conn);
        client.Shutdown(SocketShutdown.Both);
        Assert.True(SpinWait.SpinUntil(() => GenerationOf(conn) != life, 5_000), "the connection was never recycled after its client left");
        Assert.True(DiscardOf(conn) is null, "the scratch outlived its connection into the pool");
    }

    // A flush from another thread whose closed check ran before the abort, and whose arm came after the abort's MarkClosed,
    // reaching the reactor's flush queue before its own closed re-check. That window is a few instructions wide, so a test
    // hook in ArmFlush lines it up: the abort lands before the arm, and the reactor drains the queue before the re-check.
    // The flush is 8 MiB to a client that reads nothing: sent, it would hold its caller until the client read.
    private static void FlushRacingTheAbort()
    {
        var started = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int port = TestServer.StartConfigured(async conn =>
        {
            if (!await AnyByte(conn))
            {
                return;
            }
            started.TrySetResult(conn);
            await gate.Task;   // alive; the racing flush comes from the test's thread
        }, new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 256 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        }).Port;

        using Socket client = Connect(port);
        client.Send("go"u8);
        Assert.True(started.Task.Wait(5_000), "the handler never started");
        TcpConnection conn = started.Task.Result;

        using var beforeArm = new ManualResetEventSlim();
        using var abortDone = new ManualResetEventSlim();
        string drained = "the reactor never took the flush up";
        ArmFlushHookOf(null) = (c, stage) =>
        {
            if (!ReferenceEquals(c, conn))
            {
                return;
            }
            if (stage == 0)
            {
                beforeArm.Set();
                abortDone.Wait(5_000);   // the abort lands between the flush's closed check and its arm
                return;
            }
            // Armed and queued: the reactor drains the queue before this thread's closed re-check.
            if (SpinWait.SpinUntil(() => Volatile.Read(ref FlushArmedOf(c)) != 1, 2_000))
            {
                drained = Volatile.Read(ref FlushArmedOf(c)) == 2 ? "the reactor sent it" : "the reactor let it go unsent";
            }
        };

        try
        {
            Task<double> flushed = Task.Run(async () =>
            {
                conn.Write(new byte[8 * 1024 * 1024]);
                ValueTask flush = conn.FlushAsync();
                long armedAt = Stopwatch.GetTimestamp();
                await flush;
                return Stopwatch.GetElapsedTime(armedAt).TotalMilliseconds;
            });

            Assert.True(beforeArm.Wait(5_000), "the flush never got to its arm");
            conn.Abort();
            Moves.On(conn.Reactor, () => { });   // behind the abort in the reactor's queue: it has run
            abortDone.Set();

            Assert.True(flushed.Wait(1_000), $"the flush's caller was still waiting 1 s after the abort: {drained}");
            Assert.Equal("the reactor let it go unsent", drained);

            client.ReceiveTimeout = 3_000;
            int n = client.Receive(new byte[64 * 1024]);
            Assert.True(n == 0, $"the client got {n} bytes of the flush that raced the abort, where it should get only the FIN");
        }
        finally
        {
            ArmFlushHookOf(null) = null;
            gate.TrySetResult();
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.StaticField, Name = "s_armFlushHook")]
    private static extern ref Action<TcpConnection, int>? ArmFlushHookOf(TcpConnection? conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushArmed")]
    private static extern ref int FlushArmedOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_discard")]
    private static extern ref byte[]? DiscardOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_Generation")]
    private static extern int GenerationOf(TcpConnection conn);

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
