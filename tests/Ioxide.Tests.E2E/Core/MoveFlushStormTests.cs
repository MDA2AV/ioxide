using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Text;
using ioxide;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// Pushes from elsewhere - the thread pool, a timer of the reactor a connection was accepted on - at connections that are
/// moved all the time and whose handler only reads: every push is sent, whole and in order, through the connection, a
/// pipe or a stream, with the slab, segments, growth or zero-copy sends.
/// </summary>
internal static class MoveFlushStormTests
{
    public static void Register(Runner runner)
    {
        foreach ((string mode, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            Register(runner, $"pool, FlushAsync, {mode}", config(), Via.Conn, skip);
            Register(runner, $"pool, pipe, {mode}", config(), Via.Pipe, skip);
            Register(runner, $"pool, stream, {mode}", config(), Via.Stream, skip);
        }
        Register(runner, "pool, FlushAsync, segments", MoveFleet.Shared(new TcpOptions { WriteSlabSize = 1024, PoolMax = 64, WriteOverflow = WriteOverflowStrategy.Segmented }), Via.Conn, false, big: true);
        Register(runner, "pool, FlushAsync, grow", MoveFleet.Shared(new TcpOptions { WriteSlabSize = 1024, PoolMax = 64 }), Via.Conn, false, big: true);
        Register(runner, "pool, FlushAsync, zero-copy", MoveFleet.Shared(new TcpOptions { WriteSlabSize = 4096, PoolMax = 64, ZeroCopySend = true }), Via.Conn, false);
        RegisterTimers(runner);
    }

    private enum Via { Conn, Pipe, Stream }

    private static void Register(Runner runner, string name, ServerConfig config, Via via, bool skip, bool big = false)
    {
        runner.Test($"move flush storm ({name})", () =>
        {
            var pipes = new ConcurrentDictionary<TcpConnection, TcpConnectionDualPipe>();
            var streams = new ConcurrentDictionary<TcpConnection, TcpConnectionStream>();
            using var fleet = new MoveFleet(3, async conn =>
            {
                try
                {
                    if (via == Via.Pipe)
                    {
                        var pipe = pipes[conn] = new TcpConnectionDualPipe(conn);
                        while (true)
                        {
                            ReadResult r = await pipe.Input.ReadAsync();
                            pipe.Input.AdvanceTo(r.Buffer.End);
                            if (r.IsCompleted) return;
                        }
                    }
                    if (via == Via.Stream)
                    {
                        var stream = streams[conn] = new TcpConnectionStream(conn);
                        while (await stream.ReadAsync(new byte[16]) > 0) { }
                        return;
                    }
                    while ((await MoveFleet.ReadText(conn)).Length > 0) { }
                }
                finally
                {
                    conn.DecRef();
                }
            }, config);

            (Socket Client, TcpConnection Conn)[] all = Enumerable.Range(0, 12).Select(i => fleet.Connect(fleet.Reactors[i % 3])).ToArray();
            Assert.True(SpinWait.SpinUntil(() => all.All(pair => via switch
            {
                Via.Pipe   => pipes.ContainsKey(pair.Conn),
                Via.Stream => streams.ContainsKey(pair.Conn),
                _          => true,
            }), 5_000), "a handler never made its pipe or stream");
            using var shuffle = new Moves.Shuffle(fleet.Reactors);
            int lost = 0, wrong = 0, threw = 0;
            long pushed = 0;
            string firstThrow = "";
            Task[] pushing = all.Select((pair, id) => Task.Run(async () =>
            {
                var random = new Random(id);
                for (int i = 0; i < 400; i++)
                {
                    string text = $"<{id}:{i}:" + new string((char)('a' + (i % 26)), big ? random.Next(500, 6000) : random.Next(0, 40)) + ">";
                    byte[] bytes = Encoding.ASCII.GetBytes(text);
                    try
                    {
                        Task flush;
                        switch (via)
                        {
                            case Via.Pipe:
                                flush = Task.Run(async () => await pipes[pair.Conn].Output.WriteAsync(bytes));
                                break;
                            case Via.Stream:
                                flush = Task.Run(async () => await streams[pair.Conn].WriteAsync(bytes));
                                break;
                            default:
                                flush = Task.Run(async () => { pair.Conn.Write(bytes); await pair.Conn.FlushAsync(); });
                                break;
                        }
                        Task done = await Task.WhenAny(flush, Task.Delay(3_000));
                        if (done != flush)
                        {
                            Interlocked.Increment(ref lost);
                            return;
                        }
                        await flush;
                    }
                    catch (Exception e)
                    {
                        if (Interlocked.Increment(ref threw) == 1) firstThrow = e.ToString();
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
                    if (random.Next(3) == 0) await Task.Delay(1);
                }
            })).ToArray();
            Assert.True(Task.WaitAll(pushing, 100_000), "hang");
            Console.WriteLine($"   {name}: {pushed} pushed, {shuffle.Made} moves, {lost} lost, {wrong} wrong, {threw} threw {firstThrow}");
            Assert.True(lost + wrong + threw == 0, $"{lost} lost, {wrong} wrong, {threw} threw, of {pushed} with {shuffle.Made} moves");
            Assert.True(shuffle.Made > 100, $"only {shuffle.Made} moves");
        }, skip);
    }

    private static void RegisterTimers(Runner runner)
    {
        runner.Test("move flush storm (a heart-beat on a timer of the reactor it was accepted on)", () =>
        {
            int lost = 0;
            long beats = 0;
            using var fleet = new MoveFleet(3, async conn =>
            {
                Reactor accepted = Reactor.Current!;
                var over = new CancellationTokenSource();
                async Task Beat()
                {
                    var timer = new RingTimer(accepted);
                    while (!over.IsCancellationRequested)
                    {
                        await timer.DelayAsync(1);
                        if (conn.IsClosed) return;
                        conn.Write("beat"u8);
                        Task flush = conn.FlushAsync().AsTask();
                        if (await Task.WhenAny(flush, Task.Delay(3_000)) != flush)
                        {
                            Interlocked.Increment(ref lost);
                            return;
                        }
                        Interlocked.Increment(ref beats);
                        await new ReactorSwitch(accepted);
                    }
                }
                Task beat = Beat();
                try
                {
                    while ((await MoveFleet.ReadText(conn)).Length > 0) { }
                }
                finally
                {
                    over.Cancel();
                    await beat;
                    conn.DecRef();
                }
            });
            (Socket Client, TcpConnection Conn)[] all = Enumerable.Range(0, 12).Select(i => fleet.Connect(fleet.Reactors[i % 3])).ToArray();
            long made;
            using (var shuffle = new Moves.Shuffle(fleet.Reactors))
            {
                long until = Environment.TickCount64 + 4_000;
                var buffer = new byte[64 * 1024];
                while (Environment.TickCount64 < until)
                {
                    foreach ((Socket client, _) in all)
                    {
                        if (client.Available > 0) client.Receive(buffer);
                    }
                    Thread.Sleep(1);
                }
                made = shuffle.Made;
                Console.WriteLine($"   beats {beats}, moves {made}, lost {lost}");
            }
            Assert.True(lost == 0, $"{lost} of 12 heart-beats were lost (beats {beats})");
            Assert.True(beats > 0, "no heart-beat ran");
            Assert.True(made > 100, $"only {made} moves");
        });
    }
}
