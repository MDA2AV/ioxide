using System.Net.Sockets;
using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpOptions.BalanceAccepts"/> next to a reactor kept busy: what the kernel hands that one, it hands on to one
/// with less to do, which serves it from the start.
/// </summary>
internal static class AcceptBalanceTests
{
    public static void Register(Runner runner)
    {
        foreach ((string mode, Func<ServerConfig> config, bool skip) in MoveFleet.Modes())
        {
            runner.Test($"accept balance: a busy reactor hands what it accepts to the others, which serve it ({mode})", () =>
            {
                using var fleet = new MoveFleet(3, MoveFleet.Tell, On(config()), moves: false);
                using var busy = new BusyReactor(fleet.A);
                BusyReactor.AwaitReading(fleet.A);

                Socket[] clients = Enumerable.Range(0, 60).Select(_ => Moves.Connect(fleet.Port)).ToArray();
                var servedBy = new int[3];
                for (int i = 0; i < clients.Length; i++)
                {
                    string answer = MoveFleet.Exchange(clients[i], $"hello {i:D2}");
                    Assert.Equal($"hello {i:D2}", answer[1..]);
                    servedBy[answer[0] - '0']++;
                    clients[i].Dispose();
                }
                long forwarded = fleet.A.AcceptsForwarded;
                Assert.True(forwarded > 0 && servedBy[0] * 4 <= forwarded,
                    $"the busy reactor handed {forwarded} connections on and served {servedBy[0]} itself; the others served {servedBy[1]} and {servedBy[2]}");
            }, skip);

            runner.Test($"accept balance: a reactor that stops with sockets on their way to it closes them, and its stop ends ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, MoveFleet.Tell, On(config()), moves: false);
                using var busy = new BusyReactor(fleet.A);
                BusyReactor.AwaitReading(fleet.A);

                var clients = new List<Socket>();
                using (Moves.Hold(fleet.B))
                {
                    CpuReadAtOf(fleet.B) = long.MaxValue / 2;   // held, its tick is never overdue
                    while (fleet.A.AcceptsForwarded < 3)
                    {
                        Assert.True(clients.Count < 200, $"{clients.Count} connections, and {fleet.A.AcceptsForwarded} handed on");
                        clients.Add(Moves.Connect(fleet.Port));
                        SpinWait.SpinUntil(() => fleet.A.AcceptsForwarded >= 3, 20);
                    }
                    Assert.True(ArrivingAt(fleet.B) >= 3, $"{ArrivingAt(fleet.B)} sockets on their way, of {fleet.A.AcceptsForwarded} handed on");
                    fleet.B.Stop();
                }

                Assert.True(fleet.Threads[1].Join(5_000), "the stop never ended");
                Assert.Equal(0, ArrivingAt(fleet.B));
                Assert.Equal(0, Moves.SlotsOn(fleet.B));   // nothing of them was set up there
                foreach (Socket client in clients)
                {
                    AssertClosed(client);   // one left open, its descriptor with nobody, would time out
                    client.Dispose();
                }
                using Socket next = Moves.Connect(fleet.Port);
                Assert.Equal("0alive", MoveFleet.Exchange(next, "alive"));   // kept: the other has gone
            }, skip);
        }

        runner.Test("accept balance: a reactor with no group id left is handed nothing, and the busy one serves what it accepts itself", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(MoveFleet.Incremental(room: 4)), moves: false);
            (Socket Client, TcpConnection _)[] onB = Enumerable.Range(0, 4).Select(_ => fleet.Connect(fleet.B)).ToArray();
            Assert.Equal(0, Moves.RoomOn(fleet.B));
            using var busy = new BusyReactor(fleet.A);
            BusyReactor.AwaitReading(fleet.A);

            int servedByA = 0;
            for (int i = 0; i < 100 && servedByA < 5; i++)
            {
                using Socket client = Moves.Connect(fleet.Port);
                try
                {
                    Assert.Equal("0hello", MoveFleet.Exchange(client, "hello"));
                    servedByA++;
                }
                catch (Exception e) when (e is SocketException || e.Message.StartsWith("closed after", StringComparison.Ordinal))
                {
                    // the kernel gave it to the reactor with no room, which shed it
                }
            }
            Assert.True(servedByA == 5, $"the busy reactor served {servedByA} of what it accepted");
            Assert.Equal(0L, fleet.A.AcceptsForwarded);
        }, !TestServer.KernelAtLeast(6, 12));

        // Within 10 points of each other the two count as even. A machine busy with other things can keep them further apart
        // than that, and then it is the machine the test would measure.
        runner.Test("accept balance: reactors evenly busy hand nothing on", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(), moves: false);
            using var busyA = new BusyReactor(fleet.A);
            using var busyB = new BusyReactor(fleet.B);
            BusyReactor.AwaitReading(fleet.A);
            BusyReactor.AwaitReading(fleet.B);

            int lowest = 100, highest = 0;
            for (int i = 0; i < 40; i++)
            {
                using Socket client = Moves.Connect(fleet.Port);
                Assert.Equal($"hello {i:D2}", MoveFleet.Exchange(client, $"hello {i:D2}")[1..]);
                foreach (Reactor reactor in fleet.Reactors)
                {
                    int reading = BusyReactor.CpuPercent(reactor);
                    (lowest, highest) = (Math.Min(lowest, reading), Math.Max(highest, reading));
                }
                Thread.Sleep(20);
            }
            long forwarded = fleet.A.AcceptsForwarded + fleet.B.AcceptsForwarded;
            if (forwarded > 0 && highest - lowest >= 10)
            {
                throw new SkipException($"the two read from {lowest}% to {highest}%");
            }
            Assert.Equal(0L, forwarded);
        });
    }

    private static ServerConfig On(ServerConfig? config = null)
    {
        config ??= MoveFleet.Shared();
        return config with { Tcp = config.Tcp! with { BalanceAccepts = true } };
    }

    private static void AssertClosed(Socket client)
    {
        try
        {
            Assert.Equal(0, client.Receive(new byte[16]));
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionReset)
        {
            // one still in the listener's queue when it closed
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_cpuReadAtMs")]
    private static extern ref long CpuReadAtOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_arriving")]
    private static extern ref int ArrivingField(Reactor reactor);

    private static int ArrivingAt(Reactor reactor) => Volatile.Read(ref ArrivingField(reactor));
}
