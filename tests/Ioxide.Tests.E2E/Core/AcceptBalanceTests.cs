using System.Diagnostics;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpOptions.AcceptBalance"/> next to a reactor kept busy: what the kernel hands that one, it hands on to one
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
                using var fleet = new MoveFleet(3, MoveFleet.Tell, On(config()));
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
                using var fleet = new MoveFleet(2, MoveFleet.Tell, On(config()));
                using var busy = new BusyReactor(fleet.A);
                BusyReactor.AwaitReading(fleet.A);
                AwaitTick(fleet.B);   // held next, it reads nothing more: this reading counts what it has, the start-up probe too

                var clients = new List<Socket>();
                using (Moves.Hold(fleet.B))
                {
                    CpuReadAtOf(fleet.B) = long.MaxValue / 2;   // held, its tick is never overdue
                    while (fleet.A.AcceptsForwarded < 1)
                    {
                        Assert.True(clients.Count < 200, $"{clients.Count} connections, and none handed on");
                        clients.Add(Moves.Connect(fleet.Port));
                        SpinWait.SpinUntil(() => fleet.A.AcceptsForwarded >= 1, 20);
                    }
                    fleet.B.Stop();
                }

                Assert.True(fleet.Threads[1].Join(5_000), "the stop never ended");
                Assert.Equal(0, Moves.SlotsOn(fleet.B));   // nothing of them was set up there
                int closed = 0;
                foreach (Socket client in clients)
                {
                    closed += ClosedOrServedByA(client) ? 1 : 0;   // one left open, its descriptor with nobody, would time out
                    client.Dispose();
                }
                Assert.True(closed >= 1, "nothing handed on was closed");
                using Socket next = Moves.Connect(fleet.Port);
                Assert.Equal("0alive", MoveFleet.Exchange(next, "alive"));   // kept: the other has gone
            }, skip);
        }

        runner.Test("accept balance: a busy reactor hands nothing on before it has run StartAfterMs, and serves what it accepts", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(options: new AcceptBalanceOptions { StartAfterMs = 60_000, MinLifetimeMs = 0 }));
            using var busy = new BusyReactor(fleet.A);
            BusyReactor.AwaitReading(fleet.A);

            int servedByA = 0;
            for (int i = 0; i < 40; i++)
            {
                using Socket client = Moves.Connect(fleet.Port);
                string answer = MoveFleet.Exchange(client, $"hello {i:D2}");
                Assert.Equal($"hello {i:D2}", answer[1..]);
                servedByA += answer[0] == '0' ? 1 : 0;
            }
            BusyReactor.SkipUnlessStill(fleet.A);
            Assert.True(servedByA > 0, "the kernel gave the busy reactor none of 40");
            Assert.Equal(0L, fleet.A.AcceptsForwarded);
        });

        runner.Test("accept balance: in incremental mode a reactor two group ids from its cap is handed two sockets at most", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(MoveFleet.Incremental(room: 64)));
            for (int i = 0; i < 62; i++)
            {
                fleet.Connect(fleet.B);   // kept open: each holds one of its group ids
            }
            using var busy = new BusyReactor(fleet.A);
            BusyReactor.AwaitReading(fleet.A);
            AwaitTick(fleet.B);   // its reading counts the two left
            AwaitTick(fleet.A);   // and the busy one plans from it

            var clients = new List<Socket>();
            for (int i = 0; i < 20; i++)
            {
                Socket client = Moves.Connect(fleet.Port);
                clients.Add(client);   // kept open: one served keeps its group id
                try
                {
                    MoveFleet.Exchange(client, "hello");
                }
                catch (Exception e) when (e is SocketException || e.Message.StartsWith("closed after", StringComparison.Ordinal))
                {
                    // the kernel gave it to the full reactor, which shed it
                }
            }
            long forwarded = fleet.A.AcceptsForwarded;
            foreach (Socket client in clients)
            {
                client.Dispose();
            }
            BusyReactor.SkipUnlessStill(fleet.A);
            Assert.True(forwarded <= 2, $"the busy reactor handed {forwarded} sockets to one with two group ids left");
        }, !TestServer.KernelAtLeast(6, 12));

        runner.Test("accept balance: short-lived connections stay where the kernel put them, beside a busy reactor's long-lived ones", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(options: new AcceptBalanceOptions { StartAfterMs = 0 }));   // MinLifetimeMs 4 s
            for (int i = 0; i < 10; i++)
            {
                fleet.Connect(fleet.A);   // long-lived and idle: the busy one's own never end
            }
            using var busy = new BusyReactor(fleet.A);
            BusyReactor.AwaitReading(fleet.A);

            // A second for the server to count the short ones ending, wherever they went; then three more.
            var watch = Stopwatch.StartNew();
            long forwardedAtOne = -1;
            int servedByA = 0;
            while (watch.ElapsedMilliseconds < 4_000)
            {
                if (forwardedAtOne < 0 && watch.ElapsedMilliseconds >= 1_000)
                {
                    forwardedAtOne = fleet.A.AcceptsForwarded;
                }
                using Socket client = Moves.Connect(fleet.Port);
                string answer = MoveFleet.Exchange(client, "hi");
                servedByA += forwardedAtOne >= 0 && answer[0] == '0' ? 1 : 0;
            }
            long forwarded = fleet.A.AcceptsForwarded - forwardedAtOne;
            BusyReactor.SkipUnlessStill(fleet.A);
            Assert.True(servedByA > 0 && forwarded * 20 <= servedByA,
                $"over the last 3 s the busy reactor handed on {forwarded} short-lived connections and served {servedByA}");
        });

        runner.Test("accept balance: a reactor with no group id left is handed nothing, and the busy one serves what it accepts itself", () =>
        {
            using var fleet = new MoveFleet(2, MoveFleet.Tell, On(MoveFleet.Incremental(room: 4)));
            (Socket Client, TcpConnection _)[] onB = Enumerable.Range(0, 4).Select(_ => fleet.Connect(fleet.B)).ToArray();
            Assert.Equal(0, FreeGidsOf(fleet.B)!.Count);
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
            BusyReactor.SkipUnlessStill(fleet.A);   // else it had room of its own, and nothing would go anyway
            Assert.True(servedByA == 5, $"the busy reactor served {servedByA} of what it accepted");
            Assert.Equal(0L, fleet.A.AcceptsForwarded);
        }, !TestServer.KernelAtLeast(6, 12));
    }

    // Balancing from the start, whatever the connections' lifetimes, unless told otherwise.
    private static ServerConfig On(ServerConfig? config = null, AcceptBalanceOptions? options = null)
    {
        config ??= MoveFleet.Shared();
        return config with
        {
            Tcp = config.Tcp! with { AcceptBalance = options ?? new AcceptBalanceOptions { StartAfterMs = 0, MinLifetimeMs = 0 } },
        };
    }

    // True when closed: it went to the reactor that stopped, or waited in its listen queue. False when the busy one serves
    // it: it kept it, the other having no room left. One with nobody times out.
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

    private static void AwaitTick(Reactor reactor)
    {
        long readAt = Volatile.Read(ref CpuReadAtOf(reactor));
        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref CpuReadAtOf(reactor)) != readAt, 5_000), $"reactor {reactor.ShardIndex} never ticked");
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_cpuReadAtMs")]
    private static extern ref long CpuReadAtOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeGids")]
    private static extern ref Stack<ushort>? FreeGidsOf(Reactor reactor);
}
