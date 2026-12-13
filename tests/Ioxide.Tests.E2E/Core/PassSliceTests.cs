using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A pass's slice (<see cref="ServerConfig.PassSliceMs"/>): a pass that outlives it hands the kernel the sends its
/// completions queued and runs the tickers that are due, between two completions, then goes on.
/// </summary>
/// <remarks>
/// One batch, built by holding the reactor while the requests arrive: a quick request first, then slow ones, each of
/// whose handlers holds the reactor for <see cref="SpinMs"/>. The quick answer is queued first; without a slice it
/// reaches the kernel only when the pass ends, after every slow handler.
/// </remarks>
internal static class PassSliceTests
{
    private const int GraceMs = 5_000;

    // What each slow request holds its reactor for, and how many of them follow the quick one in the batch.
    private const int SpinMs = 200;
    private const int Slow = 3;

    public static void Register(Runner runner)
    {
        runner.Test("pass slice: a quick answer queued first in a long pass leaves after the slow handler that runs past the slice, not when the pass ends", () =>
        {
            double ms = QuickAnswerMs(passSliceMs: 5);
            Assert.True(ms < 2 * SpinMs - 50,
                $"the quick answer came {ms:F0} ms after the batch was let go: held for {Slow} slow handlers, not one");
        });

        runner.Test("pass slice: 0 turns it off, and a quick answer queued first in a long pass leaves when the pass ends", () =>
        {
            double ms = QuickAnswerMs(passSliceMs: 0);
            Assert.True(ms >= Slow * SpinMs - 50,
                $"the quick answer came {ms:F0} ms after the batch was let go, with the slice off: before the pass's {Slow} slow handlers were done");
        });

        runner.Test("pass slice: the tickers that come due during a long pass run within it, between two handlers", () =>
        {
            const int slow = 5;
            var ticks = new ConcurrentQueue<long>();
            (int port, Reactor reactor) = Start(passSliceMs: 5, onStart: r => r.AddTicker(() => ticks.Enqueue(Stopwatch.GetTimestamp())));
            Socket[] clients = ConnectAll(port, reactor, slow);
            try
            {
                long released = SendHeld(reactor, clients.Select(c => (c, (byte)'S')));
                foreach (Socket client in clients)
                {
                    Answered(client, (byte)'s');
                }
                long done = Stopwatch.GetTimestamp();

                // Ticks every TickMs; within the pass they can come only between two handlers, so the longest gap is about
                // a tick and a handler. Without the slice it is the whole pass, slow x SpinMs.
                long[] marks = ticks.Where(t => t > released && t < done).Prepend(released).Append(done).ToArray();
                double longest = marks.Zip(marks.Skip(1), (a, b) => Stopwatch.GetElapsedTime(a, b).TotalMilliseconds).Max();
                Assert.True(longest < Reactor.TickMs + SpinMs + 100,
                    $"{longest:F0} ms went by without a tick in a pass of {slow} handlers of {SpinMs} ms ({marks.Length - 2} ticks in it)");
            }
            finally
            {
                foreach (Socket client in clients)
                {
                    client.Dispose();
                }
            }
        });

        runner.Test("pass slice: a negative one is refused", () =>
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => _ = new Reactor(0, new ServerConfig { PassSliceMs = -1 }));
        });
    }

    // The quick request first, then Slow slow ones, into one batch: how long after the batch was let go its answer came.
    private static double QuickAnswerMs(int passSliceMs)
    {
        (int port, Reactor reactor) = Start(passSliceMs);
        Socket[] clients = ConnectAll(port, reactor, 1 + Slow);
        try
        {
            long released = SendHeld(reactor, clients.Select((c, i) => (c, (byte)(i == 0 ? 'Q' : 'S'))));
            Answered(clients[0], (byte)'q');
            double ms = Stopwatch.GetElapsedTime(released).TotalMilliseconds;
            foreach (Socket client in clients.Skip(1))
            {
                Answered(client, (byte)'s');
            }
            return ms;
        }
        finally
        {
            foreach (Socket client in clients)
            {
                client.Dispose();
            }
        }
    }

    // Answers 'Q' at once and 'S' after holding the reactor for SpinMs, inline in the completion that brought it.
    private static (int Port, Reactor Reactor) Start(int passSliceMs, Action<Reactor>? onStart = null)
    {
        (int port, Reactor reactor, _) = TestServer.StartConfigured(async conn =>
        {
            while (true)
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                int first = FirstByte(conn, snapshot);
                if (first == 'S')
                {
                    long until = Stopwatch.GetTimestamp() + SpinMs * Stopwatch.Frequency / 1000;
                    while (Stopwatch.GetTimestamp() < until)
                    {
                    }
                    conn.Write("s"u8);
                    await conn.FlushAsync();
                }
                else if (first == 'Q')
                {
                    conn.Write("q"u8);
                    await conn.FlushAsync();
                }
                if (snapshot.IsClosed)
                {
                    return;
                }
            }
        }, new ServerConfig
        {
            PassSliceMs = passSliceMs,
            RecvBufferSize = 1024,
            RecvSlots = 64,
            Tcp = new TcpOptions { WriteSlabSize = 4096, RecvQueueEntries = 64, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        }, onStart);

        // The harness's listen probe is accepted and recycled before the first client comes.
        Assert.True(SpinWait.SpinUntil(() => Moves.SlotsOn(reactor) >= 1 && Moves.LiveOn(reactor) == 0, GraceMs),
            "the harness's listen probe was never recycled");
        return (port, reactor);
    }

    private static Socket[] ConnectAll(int port, Reactor reactor, int count)
    {
        var clients = new Socket[count];
        for (int i = 0; i < count; i++)
        {
            clients[i] = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
            {
                NoDelay = true,
                ReceiveTimeout = GraceMs,
                SendTimeout = GraceMs,
            };
            clients[i].Connect(IPAddress.Loopback, port);
        }
        Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == count, GraceMs),
            $"{Moves.LiveOn(reactor)} of {count} clients were accepted");
        return clients;
    }

    // Sends each byte, in order, while the reactor is held, so that they reach it in one batch; returns when it was let go.
    private static long SendHeld(Reactor reactor, IEnumerable<(Socket Client, byte Request)> requests)
    {
        Moves.Held held = Moves.Hold(reactor);
        foreach ((Socket client, byte request) in requests)
        {
            client.Send([request]);
        }
        Thread.Sleep(50);   // every one of them in the kernel before the reactor goes on
        long released = Stopwatch.GetTimestamp();
        held.Dispose();
        return released;
    }

    private static void Answered(Socket client, byte expected)
    {
        var answer = new byte[1];
        int n = client.Receive(answer);
        Assert.True(n == 1, "never answered");
        Assert.True(answer[0] == expected, $"answered '{(char)answer[0]}', not '{(char)expected}'");
    }

    private static int FirstByte(TcpConnection conn, RecvSnapshot snapshot)
    {
        int first = -1;
        while (conn.TryGetItem(snapshot, out SpscRecvRing.Item item))
        {
            if (item.HasBuffer)
            {
                if (first < 0 && item.Len > 0)
                {
                    first = item.AsSpan()[0];
                }
                conn.ReturnBuffer(in item);
            }
        }
        return first;
    }
}
