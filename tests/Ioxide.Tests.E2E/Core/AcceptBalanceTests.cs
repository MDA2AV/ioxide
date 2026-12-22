using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpOptions.AcceptBalance"/>: what the kernel gives a reactor that is behind goes to one that is less so, which
/// serves it from the start.
/// </summary>
internal static class AcceptBalanceTests
{
    public static void Register(Runner runner)
    {
        foreach ((string mode, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            // One at a time, so there is never more than one waiting: the time its passes take is all that tells.
            runner.Test($"accept balance: a reactor in slow handlers hands most of what it accepts to the others, which serve it ({mode})", () =>
            {
                using var fleet = new MoveFleet(3, MoveFleet.Tell, On(config()));
                using var busy = new BusyReactor(fleet.A, holdMs: 20);
                var servedBy = new int[3];
                for (int i = 0; i < 90; i++)
                {
                    using Socket client = Moves.Connect(fleet.Port);
                    servedBy[Exchange(client, i)]++;
                }
                Assert.True(fleet.A.AcceptsForwarded > servedBy[0],
                    $"it handed {fleet.A.AcceptsForwarded} on and served {servedBy[0]}; the others served {servedBy[1]} and {servedBy[2]}");
            }, skip);

            runner.Test($"accept balance: a reactor that fell behind once hands on four at most to each of the others, and serves the rest ({mode})", () =>
            {
                using var fleet = new MoveFleet(3, MoveFleet.Tell, On(config()));
                int[] servedBy = ServedAfterHold(fleet, 90);   // while it was held the others accepted theirs, and may take no more for it
                Assert.True(fleet.A.AcceptsForwarded is > 0 and <= 8 && servedBy[0] > 0,
                    $"it handed {fleet.A.AcceptsForwarded} on and served {servedBy[0]}; the others served {servedBy[1]} and {servedBy[2]}");
            }, skip);

            runner.Test($"accept balance: off, a reactor that fell behind serves all it accepts ({mode})", () =>
            {
                using var fleet = new MoveFleet(3, MoveFleet.Tell, config());
                int[] servedBy = ServedAfterHold(fleet, 90);
                Assert.True(fleet.Reactors.All(reactor => reactor.AcceptsForwarded == 0) && servedBy[0] > 0,
                    $"{string.Join(", ", fleet.Reactors.Select(reactor => reactor.AcceptsForwarded))} handed on; the first served {servedBy[0]}");
            }, skip);

            runner.Test($"accept balance: a connection waits for an answer once it opens and with each message, until something is sent to it or it goes ({mode})", () =>
            {
                // Answers a question alone.
                using var fleet = new MoveFleet(1, static async conn =>
                {
                    for (string got = await MoveFleet.ReadText(conn); got.Length > 0; got = await MoveFleet.ReadText(conn))
                    {
                        if (got == "?")
                        {
                            conn.Write("yes"u8);
                            await conn.FlushAsync();
                        }
                    }
                }, config());
                void Waiting(int count, string when) => Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref UnansweredOf(fleet.A)) == count, 5_000),
                    $"{when}: {UnansweredOf(fleet.A)} wait, not {count}");
                Socket[] clients = [.. Enumerable.Range(0, 3).Select(_ => Moves.Connect(fleet.Port))];
                Waiting(3, "three opened");
                foreach ((string message, int count) in new[] { ("?", 2), ("?", 2), ("!", 3), ("!", 3), ("?", 2) })
                {
                    clients[0].Send(Encoding.ASCII.GetBytes(message));
                    if (message == "?")
                    {
                        MoveFleet.Receive(clients[0], 3);
                    }
                    Waiting(count, $"one said {message}");
                }
                clients[1].Dispose();
                Waiting(1, "one that waited went");
                clients[0].Dispose();
                MoveFleet.AwaitLive(fleet.A, 1);
                Waiting(1, "one that was answered went");
                clients[2].Dispose();
                Waiting(0, "the last went");
            }, skip);

            runner.Test($"accept balance: a reactor that stops with sockets on their way to it closes them, and its stop ends ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, MoveFleet.Tell, On(config()));
                fleet.Connect(fleet.B);   // it accepts: held in its first pass, it would arm its listener only as it stops
                var clients = new List<Socket>();
                using (Moves.Hold(fleet.B))
                {
                    PassStartMsOf(fleet.B) = long.MaxValue;   // as if it waited: seen to be held, it would be handed nothing
                    using (Hold(fleet.A))
                    {
                        clients.AddRange(Enumerable.Range(0, 40).Select(_ => Moves.Connect(fleet.Port)));
                    }
                    Assert.True(SpinWait.SpinUntil(() => fleet.A.AcceptsForwarded > 0, 5_000), "none of 40 was handed on");
                    fleet.B.Stop();
                }

                Assert.True(fleet.Threads[1].Join(5_000), "the stop never ended");
                Assert.Equal(1, Moves.SlotsOn(fleet.B));   // the first client's: nothing of the others was set up there
                int closed = 0;
                foreach (Socket client in clients)
                {
                    closed += ClosedOrServedByA(client) ? 1 : 0;   // one left open, its descriptor with nobody, would time out
                    client.Dispose();
                }
                Assert.True(closed > 0, "nothing handed on was closed");
                using Socket next = Moves.Connect(fleet.Port);
                Assert.Equal("0alive", MoveFleet.Exchange(next, "alive"));   // the other has gone
            }, skip);
        }

        runner.Test("accept balance: in incremental mode a reactor at its cap is handed nothing, and hands all it accepts to the other", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(MoveFleet.Incremental(room: 64)));
            for (int i = 0; i < 64; i++)
            {
                fleet.Connect(fleet.B);   // kept open: each holds one of its group ids
            }
            Moves.On(fleet.B, () => { });   // a pass, which publishes that it has no room
            long before = fleet.A.AcceptsForwarded;

            Assert.Equal(20, ServedAfterHold(fleet, 20)[0]);   // the kernel gave the full one some: those it handed on
            Assert.Equal(before, fleet.A.AcceptsForwarded);
            Assert.True(fleet.B.AcceptsForwarded > 0, "the kernel gave the full reactor none of 20");
        }, !TestServer.KernelAtLeast(6, 12));

        runner.Test("accept balance: a reactor out of its shared ring's buffers is handed nothing until they come back, and hands what it accepts to the other", () =>
        {
            const int Slots = 32;
            var hold = new BufferHold();
            using var fleet = new MoveFleet(2, hold.Handle, On(MoveFleet.Shared() with { RecvSlots = Slots }));
            // Two that wait: before Linux 6.8 a tick takes one out of the line to try it. Here before the buffers go: a recv armed
            // with none left starves at once, and its reactor hands the next connection on.
            Socket[] starved = [fleet.Connect(fleet.B).Client, fleet.Connect(fleet.B).Client];
            Moves.On(fleet.B, static () => { });   // their handlers have started, so they hold nothing
            hold.Take(fleet, Slots);
            foreach (Socket client in starved)
            {
                client.Send("late"u8);
            }
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref StarvedParksOf(fleet.B)) >= 2, 5_000), "their recvs never ran out of buffers");
            Moves.On(fleet.B, () => { });
            long before = fleet.A.AcceptsForwarded;

            Assert.Equal(20, ServedAfterHold(fleet, 20)[0]);
            Assert.Equal(before, fleet.A.AcceptsForwarded);

            hold.Release(fleet.B);
            Assert.True(starved.All(client => MoveFleet.Receive(client, 5) == "1late"), "one that waited for a buffer was not served");
            ServedAfterHold(fleet, 60);
            Assert.True(fleet.A.AcceptsForwarded > before, "with its buffers back, it was still handed nothing");
        });
    }

    // Clients that connect while the first reactor is held, so what the kernel gives it waits, and how many of them each
    // reactor serves. Each says hello and is told by whom.
    private static int[] ServedAfterHold(MoveFleet fleet, int count)
    {
        Socket[] clients;
        using (Hold(fleet.A))
        {
            clients = [.. Enumerable.Range(0, count).Select(_ => Moves.Connect(fleet.Port))];
            foreach (Reactor other in fleet.Reactors.Where(reactor => reactor != fleet.A))
            {
                Moves.On(other, static () => { });
                Moves.On(other, static () => { });   // in a pass that began after the last connect: it has accepted all of its own
            }
        }
        var servedBy = new int[fleet.Reactors.Length];
        for (int i = 0; i < count; i++)
        {
            servedBy[Exchange(clients[i], i)]++;
        }
        foreach (Socket client in clients)
        {
            client.Dispose();
        }
        return servedBy;
    }

    // Held for this long at least once it is let go: its pass was a long one, whatever the clock's grain.
    private static Held Hold(Reactor reactor) => new(Moves.Hold(reactor), Environment.TickCount64 + 100);

    private sealed record Held(Moves.Held Reactor, long UntilMs) : IDisposable
    {
        public void Dispose()
        {
            Thread.Sleep((int)Math.Max(0, UntilMs - Environment.TickCount64));
            Reactor.Dispose();
        }
    }

    // Says hello, and returns which reactor answered.
    private static int Exchange(Socket client, int i)
    {
        string answer = MoveFleet.Exchange(client, $"hello {i:D2}");
        Assert.Equal($"hello {i:D2}", answer[1..]);
        return answer[0] - '0';
    }

    private static ServerConfig On(ServerConfig config) => config with { Tcp = config.Tcp! with { AcceptBalance = true } };

    // A handler that, on the reactor asked, holds what a connection is sent, in the buffer it came in, until let go; it
    // answers the rest as MoveFleet.Tell does.
    private sealed class BufferHold
    {
        private readonly ConcurrentQueue<TaskCompletionSource> _gates = new();
        private Reactor? _on;

        public async Task Handle(TcpConnection conn)
        {
            if (!ReferenceEquals(conn.Reactor, Volatile.Read(ref _on)))
            {
                await MoveFleet.Tell(conn);
                return;
            }

            var gate = new TaskCompletionSource();   // its own: a task's first awaiter alone continues inline, the rest on the pool
            _gates.Enqueue(gate);
            await gate.Task;
            while ((await MoveFleet.ReadText(conn)).Length > 0)
            {
                // each delivery's buffers handed back, until the peer closes
            }
        }

        // Connections on B, each sent one message: one delivery, one buffer held.
        public void Take(MoveFleet fleet, int count)
        {
            Volatile.Write(ref _on, fleet.B);
            for (int i = 0; i < count; i++)
            {
                fleet.Connect(fleet.B).Client.Send("held"u8);
            }
            // A handler decides as it starts, which can be after Connect has its connection.
            Assert.True(SpinWait.SpinUntil(() => _gates.Count == count, 5_000), $"{_gates.Count} of {count} handlers held what they were sent");
            Volatile.Write(ref _on, null);
        }

        // On the reactor, where each handler then goes on.
        public void Release(Reactor reactor) => reactor.ScheduleOnReactor(static state =>
        {
            foreach (TaskCompletionSource gate in (ConcurrentQueue<TaskCompletionSource>)state!)
            {
                gate.TrySetResult();
            }
        }, _gates);
    }

    // True when closed: it went to the reactor that stopped, or waited in its listen queue. False when the one left serves
    // it. One with nobody times out.
    private static bool ClosedOrServedByA(Socket client)
    {
        try
        {
            client.Send("hello"u8);
            var buffer = new byte[6];
            int got = 0;
            while (got < buffer.Length)
            {
                int n = client.Receive(buffer, got, buffer.Length - got, SocketFlags.None);
                if (n == 0)
                {
                    return true;
                }
                got += n;
            }
            Assert.Equal("0hello", Encoding.ASCII.GetString(buffer));
            return false;
        }
        catch (SocketException e) when (e.SocketErrorCode is SocketError.ConnectionReset or SocketError.ConnectionAborted or SocketError.Shutdown)
        {
            return true;   // one still in the listener's queue when it closed
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_unanswered")]
    private static extern ref int UnansweredOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_passStartMs")]
    private static extern ref long PassStartMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_starvedParks")]
    private static extern ref long StarvedParksOf(Reactor reactor);
}
