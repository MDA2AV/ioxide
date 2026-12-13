using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A pass's slice (<see cref="ServerConfig.PassSliceMs"/>): a pass that outlives it hands the kernel the sends its
/// completions queued, and runs the rebalancer's tick if one is due, between two completions, then goes on. Every other
/// ticker waits for the pass to end, and keeps its turn there.
/// </summary>
/// <remarks>
/// One batch, built by holding the reactor while the requests arrive: a quick request first, then slow ones, each of
/// whose handlers holds the reactor for <see cref="SpinMs"/>. The order the kernel hands them over in is its own (its
/// deferred task work), so the handlers write down the order they ran in, and a test whose quick request ran with too
/// few slow ones after it has nothing to show and is skipped. Passes back to back are waves of brief requests, each
/// sent while the pass before it runs.
/// </remarks>
internal static class PassSliceTests
{
    private const int GraceMs = 5_000;

    // What each slow request holds its reactor for, and how many of them are sent after the quick one.
    private const int SpinMs = 200;
    private const int Slow = 3;

    // What each brief request holds its reactor for: many of them make a long pass with a slice between every two.
    private const int BriefMs = 20;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_passTicker")]
    private static extern ref Action? PassTickerOf(Reactor reactor);

    public static void Register(Runner runner)
    {
        runner.Test("pass slice: a quick answer queued in a long pass leaves after the slow handler running when the slice ran out, not when the pass ends", () =>
        {
            (double ms, int slowAfter) = QuickAnswer(passSliceMs: 5);
            if (slowAfter < 1)
            {
                throw new SkipException("the kernel handed the quick request over last in its batch: no slow handler ran after it");
            }
            Assert.True(ms < 2 * SpinMs - 50,
                $"the quick answer left {ms:F0} ms after its handler ran: held for the {slowAfter} slow handlers after it, not one");
        });

        runner.Test("pass slice: 0 turns it off, and a quick answer queued in a long pass leaves when the pass ends", () =>
        {
            (double ms, int slowAfter) = QuickAnswer(passSliceMs: 0);
            if (slowAfter < 2)
            {
                throw new SkipException($"the kernel handed the quick request over with {slowAfter} slow one(s) after it: too few to tell");
            }
            Assert.True(ms >= slowAfter * SpinMs - 50,
                $"the quick answer left {ms:F0} ms after its handler ran, with the slice off: before the {slowAfter} slow handlers after it were done");
        });

        runner.Test("pass slice: the rebalancer's tick, as it comes due during a long pass, runs within it between two handlers", () =>
        {
            var ticks = new ConcurrentQueue<long>();
            (double longest, int count) = LongestGapInPass(onStart: r => PassTickerOf(r) = () => ticks.Enqueue(Stopwatch.GetTimestamp()), ticks);

            // Due every TickMs; within the pass it can run only between two handlers, so the longest gap is about a tick
            // and a handler. Without it, the whole pass.
            Assert.True(longest < Reactor.TickMs + SpinMs + 100,
                $"{longest:F0} ms went by without the rebalancer's tick in a pass of 5 handlers of {SpinMs} ms ({count} ticks in it)");
        });

        runner.Test("pass slice: every other ticker waits for a long pass to end, after every completion reaped with it", () =>
        {
            var ticks = new ConcurrentQueue<long>();
            (double longest, int count) = LongestGapInPass(onStart: r => r.AddTicker(() => ticks.Enqueue(Stopwatch.GetTimestamp())), ticks);
            Assert.True(count == 0 && longest >= 5 * SpinMs - 100,
                $"a ticker added with AddTicker ran {count} time(s) within a pass of 5 handlers of {SpinMs} ms (longest gap {longest:F0} ms)");
        });

        runner.Test("pass slice: long passes back to back, the rebalancer's tick running within them on a turn of its own, still give every other ticker its turn as each one ends", () =>
        {
            (double tickerGap, double passTickGap, int passTicks, double waveMs) = TickerGapsOverPasses();

            // A ticker added with AddTicker runs between passes, so here as each one ends: at most a wave apart, the kernel
            // handing a wave over in one pass or several. Losing its turn to the rebalancer's tick within them, it runs at
            // one pass's end in several.
            Assert.True(tickerGap < waveMs + Reactor.TickMs + 150,
                $"{tickerGap:F0} ms went by without a ticker added with AddTicker, over waves of {waveMs:F0} ms of handlers back to back");

            // The rebalancer's tick keeps its own pace within the passes and across their ends: about a tick and a handler.
            Assert.True(passTicks > 0, "the rebalancer's tick never ran within the passes");
            Assert.True(passTickGap < Reactor.TickMs + BriefMs + 100,
                $"{passTickGap:F0} ms went by without the rebalancer's tick ({passTicks} in the passes)");
        });

        runner.Test("pass slice: a negative one is refused", () =>
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => _ = new Reactor(0, new ServerConfig { PassSliceMs = -1 }));
        });
    }

    // The quick request, then Slow slow ones, into one batch: how long after its handler ran the quick answer reached the
    // client, and how many slow handlers ran after it.
    private static (double Ms, int SlowAfter) QuickAnswer(int passSliceMs)
    {
        var ran = new ConcurrentQueue<(char Request, long At)>();
        (int port, Reactor reactor) = Start(passSliceMs, ran);
        Socket[] clients = ConnectAll(port, reactor, 1 + Slow);
        try
        {
            SendHeld(reactor, clients.Select((c, i) => (c, (byte)(i == 0 ? 'Q' : 'S'))));
            Answered(clients[0], (byte)'q');
            long arrived = Stopwatch.GetTimestamp();
            foreach (Socket client in clients.Skip(1))
            {
                Answered(client, (byte)'s');
            }

            (char Request, long At)[] order = ran.ToArray();
            int quick = Array.FindIndex(order, r => r.Request == 'Q');
            Assert.True(quick >= 0, "the quick request's handler never ran");
            return (Stopwatch.GetElapsedTime(order[quick].At, arrived).TotalMilliseconds, order.Length - quick - 1);
        }
        finally
        {
            foreach (Socket client in clients)
            {
                client.Dispose();
            }
        }
    }

    // Five slow requests into one batch, a pass of about 5 x SpinMs: the longest gap between two ticks within it, the
    // pass's start and end counted as ticks, and how many ticks there were.
    private static (double Longest, int Count) LongestGapInPass(Action<Reactor> onStart, ConcurrentQueue<long> ticks)
    {
        const int slow = 5;
        var ran = new ConcurrentQueue<(char Request, long At)>();
        (int port, Reactor reactor) = Start(passSliceMs: 5, ran, onStart);
        Socket[] clients = ConnectAll(port, reactor, slow);
        try
        {
            SendHeld(reactor, clients.Select(c => (c, (byte)'S')));
            foreach (Socket client in clients)
            {
                Answered(client, (byte)'s');
            }

            // From the first handler's start to the last one's end.
            long[] starts = ran.Select(r => r.At).Order().ToArray();
            long first = starts[0], last = starts[^1] + SpinMs * Stopwatch.Frequency / 1000;
            long[] within = ticks.Where(t => t > first && t < last).ToArray();
            long[] marks = within.Prepend(first).Append(last).ToArray();
            double longest = marks.Zip(marks.Skip(1), (a, b) => Stopwatch.GetElapsedTime(a, b).TotalMilliseconds).Max();
            return (longest, within.Length);
        }
        finally
        {
            foreach (Socket client in clients)
            {
                client.Dispose();
            }
        }
    }

    // Three waves of brief requests, each sent while the reactor works through the one before, so that the passes come
    // back to back, with a slice between every two handlers; the kernel hands a wave over in one pass or several. From the
    // first handler's start to the last one's end: the longest gap between two runs of a ticker added with AddTicker, and
    // between two of the rebalancer's tick, the start and end counted as runs; how many times the rebalancer's tick ran;
    // and a wave's length.
    private static (double TickerGap, double PassTickGap, int PassTicks, double WaveMs) TickerGapsOverPasses()
    {
        const int perWave = 50, waves = 3;
        var ran = new ConcurrentQueue<(char Request, long At)>();
        var passTicks = new ConcurrentQueue<long>();
        var tickerRuns = new ConcurrentQueue<long>();
        (int port, Reactor reactor) = Start(passSliceMs: 5, ran, onStart: r =>
        {
            PassTickerOf(r) = () => passTicks.Enqueue(Stopwatch.GetTimestamp());
            r.AddTicker(() => tickerRuns.Enqueue(Stopwatch.GetTimestamp()));
        });

        // Two sets taking turns: a set's handlers are back at their reads by the time its next wave comes.
        Socket[] clients = ConnectAll(port, reactor, 2 * perWave);
        Socket[][] sets = [clients[..perWave], clients[perWave..]];
        try
        {
            SendHeld(reactor, sets[0].Select(c => (c, (byte)'B')));
            for (int wave = 1; wave < waves; wave++)
            {
                // Into the pass before, well before it ends: what comes in during a pass waits for the next.
                Thread.Sleep(wave == 1 ? 300 : perWave * BriefMs);
                foreach (Socket client in sets[wave % 2])
                {
                    client.Send([(byte)'B']);
                }
            }
            for (int wave = 0; wave < waves; wave++)
            {
                foreach (Socket client in sets[wave % 2])
                {
                    Answered(client, (byte)'b');
                }
            }

            long[] starts = ran.Select(r => r.At).Order().ToArray();
            Assert.True(starts.Length == waves * perWave, $"{starts.Length} of {waves * perWave} brief handlers ran");
            long first = starts[0], last = starts[^1] + BriefMs * Stopwatch.Frequency / 1000;
            return (LongestGap(tickerRuns, first, last), LongestGap(passTicks, first, last),
                passTicks.Count(t => t > first && t < last), perWave * BriefMs);
        }
        finally
        {
            foreach (Socket client in clients)
            {
                client.Dispose();
            }
        }
    }

    // The longest gap, in ms, between two of the times from first to last, those two counted.
    private static double LongestGap(IEnumerable<long> times, long first, long last)
    {
        long[] marks = times.Where(t => t > first && t < last).Order().Prepend(first).Append(last).ToArray();
        return marks.Zip(marks.Skip(1), (a, b) => Stopwatch.GetElapsedTime(a, b).TotalMilliseconds).Max();
    }

    // Answers 'Q' at once, 'S' after holding the reactor for SpinMs and 'B' for BriefMs, inline in the completion that
    // brought it, and writes down when each request's handler ran.
    private static (int Port, Reactor Reactor) Start(int passSliceMs, ConcurrentQueue<(char Request, long At)> ran,
        Action<Reactor>? onStart = null)
    {
        (int port, Reactor reactor, _) = TestServer.StartConfigured(async conn =>
        {
            while (true)
            {
                RecvSnapshot snapshot = await conn.ReadAsync();
                int first = FirstByte(conn, snapshot);
                if (first == 'S' || first == 'B')
                {
                    long now = Stopwatch.GetTimestamp();
                    ran.Enqueue(((char)first, now));
                    long until = now + (first == 'S' ? SpinMs : BriefMs) * Stopwatch.Frequency / 1000;
                    while (Stopwatch.GetTimestamp() < until)
                    {
                    }
                    conn.Write(first == 'S' ? "s"u8 : "b"u8);
                    await conn.FlushAsync();
                }
                else if (first == 'Q')
                {
                    ran.Enqueue(('Q', Stopwatch.GetTimestamp()));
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

    // Sends each byte, in order, while the reactor is held, so that they reach it in one batch.
    private static void SendHeld(Reactor reactor, IEnumerable<(Socket Client, byte Request)> requests)
    {
        Moves.Held held = Moves.Hold(reactor);
        foreach ((Socket client, byte request) in requests)
        {
            client.Send([request]);
        }
        Thread.Sleep(50);   // every one of them in the kernel before the reactor goes on
        held.Dispose();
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
