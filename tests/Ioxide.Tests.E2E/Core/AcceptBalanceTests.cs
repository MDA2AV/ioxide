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
                Assert.True(SpinWait.SpinUntil(() => fleet.Reactors.All(reactor => HandedLatelyOf(reactor) == 0), 5_000),
                    $"with every client gone, {string.Join(", ", fleet.Reactors.Select(reactor => HandedLatelyOf(reactor)))} still count as new");
            }, skip);

            runner.Test($"accept balance: a reactor that fell behind once hands on few to each of the others, and serves the rest ({mode})", () =>
            {
                const int Count = 150;
                ServerConfig given = config();   // with room for all of them on any one reactor: a full one hands on whatever the limits
                using var fleet = new MoveFleet(3, MoveFleet.Tell, On(given.Incremental is { } rings ? given with { Incremental = rings with { MaxConnections = Count } } : given));
                int[] servedBy = ServedAfterHold(fleet, Count);
                int most = (servedBy[1] / 16 + 8) + (servedBy[2] / 16 + 8);   // a sixteenth of what each has in the end, and eight more
                Assert.True(fleet.A.AcceptsForwarded > 0 && fleet.A.AcceptsForwarded <= most && servedBy[0] > 0,
                    $"it handed {fleet.A.AcceptsForwarded} on, not {most} at most, and served {servedBy[0]}; the others served {servedBy[1]} and {servedBy[2]}");
            }, skip);

            runner.Test($"accept balance: connections handed on are new for three seconds, and those not used for three are quiet ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, MoveFleet.Tell, On(config()));
                Socket[] clients = ConnectedInHold(fleet, 40);
                void Use()
                {
                    for (int i = 0; i < clients.Length; i++)
                    {
                        Exchange(clients[i], i);
                    }
                }
                void Counted(long lately, int quiet, string when)
                {
                    (long, int) Counts() => (fleet.Reactors.Sum(reactor => (long)HandedLatelyOf(reactor)), fleet.Reactors.Sum(reactor => QuietOf(reactor)));
                    SpinWait.SpinUntil(() => Counts() == (lately, quiet), 5_000);
                    Assert.Equal((when, (lately, quiet)), (when, Counts()));
                }

                Use();
                long handed = fleet.A.AcceptsForwarded + fleet.B.AcceptsForwarded;
                Assert.True(handed > 0, "none of 40 was handed on");
                Counted(handed, 0, "new");
                Pass(fleet, static conn => HandedOverMsOf(conn) -= HandedOverMsOf(conn) == 0 ? 0 : 3_000);
                Counted(0, 0, "in use for three seconds");
                Pass(fleet, static conn => (ReadParkedMsOf(conn), FlushDoneMsOf(conn)) = (ReadParkedMsOf(conn) - 3_000, 0));
                Counted(0, clients.Length, "quiet for three seconds");
                Use();
                Counted(0, 0, "in use again");
                foreach (Socket client in clients)
                {
                    client.Dispose();
                }
            }, skip);

            runner.Test($"accept balance: a quiet connection is in use again once something comes in on it, or goes out ({mode})", () =>
            {
                using var fleet = new MoveFleet(2, static async conn =>
                {
                    while ((await MoveFleet.ReadText(conn)).Length > 0)
                    {
                    }
                }, On(config()));
                (Socket client, TcpConnection conn) = fleet.Connect();
                void Counted(int quiet, string when)
                {
                    SpinWait.SpinUntil(() => QuietOf(fleet.A) == quiet, 5_000);
                    Assert.Equal((when, quiet), (when, QuietOf(fleet.A)));
                }
                foreach ((string used, Action use) in new (string, Action)[]
                {
                    ("something came in", () => client.Send("x"u8)),
                    ("something went out", () => Moves.On(fleet.A, () =>
                    {
                        conn.Write("x"u8);
                        _ = conn.FlushAsync();
                    })),
                })
                {
                    Pass(fleet, static conn => (ReadParkedMsOf(conn), FlushDoneMsOf(conn)) = (ReadParkedMsOf(conn) - 3_000, 0));
                    Counted(1, "not used for three seconds");
                    use();
                    Counted(0, used);
                }
            }, skip);

            runner.Test($"accept balance: a connection that sends is in use however long that takes, and one that has ended is not quiet, though its client stays ({mode})", () =>
            {
                var more = new byte[32 << 20];   // than the kernel takes ahead of its client
                using var fleet = new MoveFleet(2, async conn =>
                {
                    while (await MoveFleet.ReadText(conn) == "more")
                    {
                        conn.Write(more);
                        await conn.FlushAsync();
                    }
                }, On(config()));
                (Socket client, _) = fleet.Connect();
                int QuietAtNextTick()   // with nothing asked for, and no send done, for three seconds
                {
                    Pass(fleet, static conn => (ReadParkedMsOf(conn), FlushDoneMsOf(conn)) = (ReadParkedMsOf(conn) - 3_000, FlushDoneMsOf(conn) - 3_000));
                    Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref NextCheckMsOf(fleet.A)[0]) != 0, 5_000), "no tick came");
                    return QuietOf(fleet.A);
                }

                client.Send("more"u8);
                Assert.True(SpinWait.SpinUntil(() => client.Available > 0, 5_000), "it sent nothing");
                Assert.Equal(("while it sends", 0), ("while it sends", QuietAtNextTick()));
                MoveFleet.Receive(client, more.Length);
                Assert.True(SpinWait.SpinUntil(() => QuietAtNextTick() == 1, 5_000), "it is not quiet once that is over");

                client.Send("bye"u8);
                Assert.Equal(0, client.Receive(new byte[1]));   // its handler has ended
                Assert.Equal(("once it has ended", 0), ("once it has ended", QuietAtNextTick()));
            }, skip);

            runner.Test($"accept balance: off, a reactor that fell behind serves all it accepts ({mode})", () =>
            {
                using var fleet = new MoveFleet(3, MoveFleet.Tell, config());
                int[] servedBy = ServedAfterHold(fleet, 90);
                Assert.True(fleet.Reactors.All(reactor => reactor.AcceptsForwarded == 0) && servedBy[0] > 0,
                    $"{string.Join(", ", fleet.Reactors.Select(reactor => reactor.AcceptsForwarded))} handed on; the first served {servedBy[0]}");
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
            long before = fleet.A.AcceptsForwarded;

            Assert.Equal(20, ServedAfterHold(fleet, 20)[0]);   // the kernel gave the full one some: those it handed on
            Assert.Equal(before, fleet.A.AcceptsForwarded);
            Assert.True(fleet.B.AcceptsForwarded > 0, "the kernel gave the full reactor none of 20");
        }, !TestServer.KernelAtLeast(6, 12));
    }

    // Clients that connect while the first reactor is held, so what the kernel gives it waits, and how many of them each
    // reactor serves. Each says hello and is told by whom.
    private static int[] ServedAfterHold(MoveFleet fleet, int count)
    {
        Socket[] clients = ConnectedInHold(fleet, count);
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

    private static Socket[] ConnectedInHold(MoveFleet fleet, int count)
    {
        using Held held = Hold(fleet.A);
        Socket[] clients = [.. Enumerable.Range(0, count).Select(_ => Moves.Connect(fleet.Port))];
        foreach (Reactor other in fleet.Reactors.Where(reactor => reactor != fleet.A))
        {
            Moves.On(other, static () => { });
            Moves.On(other, static () => { });   // in a pass that began after the last connect: it has accepted all of its own
        }
        return clients;
    }

    // As if time had passed for the connections, each of which the next tick checks.
    private static void Pass(MoveFleet fleet, Action<TcpConnection> shift)
    {
        foreach (Reactor reactor in fleet.Reactors)
        {
            Moves.On(reactor, () =>
            {
                Array.Clear(NextCheckMsOf(reactor));
                foreach (TcpConnection? conn in SlotsOf(reactor))
                {
                    if (conn is not null)
                    {
                        shift(conn);
                    }
                }
            });
        }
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

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_quiet")]
    private static extern ref int QuietOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_handedLately")]
    private static extern ref int HandedLatelyOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slots")]
    private static extern ref TcpConnection?[] SlotsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "HandedOverMs")]
    private static extern ref long HandedOverMsOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "ReadParkedMs")]
    private static extern ref long ReadParkedMsOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "FlushDoneMs")]
    private static extern ref long FlushDoneMsOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_nextCheckMs")]
    private static extern ref long[] NextCheckMsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_passStartMs")]
    private static extern ref long PassStartMsOf(Reactor reactor);
}
