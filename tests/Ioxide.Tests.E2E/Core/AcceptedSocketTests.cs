using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using ioxide;
using Microsoft.Win32.SafeHandles;

namespace Ioxide.Tests;

/// <summary>
/// The sockets a reactor has accepted and not made connections of yet when it ends, by a stop or a fault. Only its
/// completion queue knows of them: one left there stays open with nobody to serve it, and its client waits for good.
/// </summary>
internal static class AcceptedSocketTests
{
    private const string Thrown = "a read continuation that throws, on purpose";
    private const int Waiting = 40;   // clients that one accept takes at once
    private const int EBADF = 9;

    public static void Register(Runner runner)
    {
        RegisterStopBeforeFirstPass(runner);
        RegisterFaultInBatch(runner);
        RegisterFaultInSetup(runner);
    }

    // The accept is armed and not submitted yet when the stop comes, so the stop's own submit accepts whoever waits.
    private static void RegisterStopBeforeFirstPass(Runner runner)
    {
        foreach ((string queue, uint ringEntries, bool withOp, bool skip) in new[]
        {
            ("all in its completion queue", 256u, false, false),
            ("more than its completion queue holds", 8u, false, KernelLosesOverflow),
            ("a ring op's completion queued behind them, which still reaches its waiter", 256u, true, false),
        })
        {
            runner.Test($"accept: a stop before the first pass closes the sockets it accepts itself ({queue})", () =>
            {
                int port = TestServer.NextPort();
                int handlers = 0;
                Exception? fault = null;
                var op = new RingOpSource();
                ValueTask<int> opEnd = default;
                var clients = new List<Socket>();
                var reactor = new Reactor(0, Config(port, ringEntries: ringEntries))
                {
                    TcpHandle = _ =>
                    {
                        handlers++;
                        return Task.CompletedTask;
                    },
                    OnStart = r =>
                    {
                        Connect(clients, port, Waiting);   // into the backlog: the listener is open and no accept submitted
                        if (withOp)
                        {
                            opEnd = op.Prepare();
                            r.SubmitSend(-1, 0, 0, op);   // no such descriptor: it completes as it is submitted
                        }
                        r.Stop();
                    },
                    OnFault = (_, e) => fault = e,
                };

                try
                {
                    var thread = new Thread(reactor.Run) { IsBackground = true };
                    thread.Start();
                    Assert.True(thread.Join(10_000), "the reactor did not stop");
                    Assert.True(fault is null, $"it faulted: {fault}");
                    Assert.Equal(0, handlers);
                    AssertAllEnded(clients);
                    AssertAccepted(clients, all: ringEntries > Waiting);
                    Assert.True(!withOp || opEnd is { IsCompletedSuccessfully: true, Result: -EBADF }, "the ring op's completion was lost");
                }
                finally
                {
                    clients.ForEach(client => client.Dispose());
                }
            }, skip);
        }
    }

    // One batch, in the order the reactor's sockets were woken: a socket accepted, the receive whose dispatch throws, and
    // sockets accepted behind it, on a second port, as an accept takes all that wait on its own at once.
    private static void RegisterFaultInBatch(Runner runner)
    {
        bool newestFirst = !TestServer.KernelAtLeast(6, 5);   // the order of a batch before that
        foreach ((string mode, bool incremental, uint ringEntries, bool stops, bool sheds, bool skip) in new[]
        {
            ("shared ring", false, 256u, false, false, newestFirst),
            ("shared ring, more than its completion queue holds", false, 8u, false, false, KernelLosesOverflow),
            ("shared ring, the last one ahead closed for a stop", false, 256u, true, false, newestFirst),
            ("incremental", true, 256u, false, false, !TestServer.KernelAtLeast(6, 12)),
            ("incremental, the one ahead shed at the limit of connections", true, 256u, false, true, !TestServer.KernelAtLeast(6, 12)),
        })
        {
            runner.Test($"accept: a reactor that faults closes the sockets accepted behind the completion that threw, and none dispatched ahead of it ({mode})", () =>
            {
                (int port, int secondPort) = (TestServer.NextPort(), TestServer.NextPort());
                int lastAhead = stops ? 2 : 1;   // of the clients
                var sockets = new List<(int Fd, string? Target)>();   // of the connections its handler was given
                using var hung = new ManualResetEventSlim();
                var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                bool dispatchedAhead = false;
                Exception? fault = null;
                var clients = new List<Socket>();
                var files = new List<SafeFileHandle> { File.OpenHandle("/dev/null") };
                int firstFile = FdOf(files[0]);

                var reactor = new Reactor(0, Config(port, incremental, ringEntries, secondPort, maxConnections: sheds ? 1 : 64))
                {
                    TcpHandle = async connection =>
                    {
                        sockets.Add((connection.ClientFd, TargetOf(connection.ClientFd)));
                        if (sockets.Count == 1)
                        {
                            Wire.ReadPath(connection, await connection.ReadAsync());   // so its receive is armed by now
                            // Hung by hand, it runs inside the receive's dispatch, where a throw ends the reactor.
                            connection.ReadAsync().GetAwaiter().UnsafeOnCompleted(() =>
                            {
                                dispatchedAhead = stops || sheds ? SpinWait.SpinUntil(() => Ended(clients[lastAhead]), 1_000) : sockets.Count == 2;
                                for (int i = 0; i < 4; i++)
                                {
                                    files.Add(File.OpenHandle("/dev/null"));   // on the number of the one closed ahead, if one was
                                }
                                throw new InvalidOperationException(Thrown);
                            });
                            hung.Set();
                        }
                        else if (stops)
                        {
                            connection.Reactor.Stop();   // seen by the rest of the batch
                        }
                        await held.Task;
                    },
                    OnFault = (_, e) => fault = e,
                };

                Thread thread = Start(reactor);
                try
                {
                    Connect(clients, port, 1);
                    clients[0].Send("x"u8);
                    Assert.True(hung.Wait(5_000), "the first connection's handler never read");

                    HoldWhile(reactor, () =>
                    {
                        Connect(clients, port, lastAhead);
                        clients[0].Send(new byte[firstFile]);   // the receive's result: a number that is no accepted socket
                        Connect(clients, secondPort, Waiting);
                    });
                    Assert.True(thread.Join(10_000), "the reactor did not end");
                    Assert.True(fault is { Message: Thrown }, $"it did not fault as meant to: {fault}");
                    Assert.True(dispatchedAhead, "the accept meant to be ahead of the fault was not dispatched before it");

                    AssertAllEnded(clients);
                    AssertAccepted(clients[(lastAhead + 1)..], all: ringEntries > Waiting);
                    Assert.True(sheds || TargetOf(sockets[1].Fd) == sockets[1].Target, "the socket of a connection its handler still holds was closed");
                    Assert.True(files.TrueForAll(file => TargetOf(FdOf(file)) == "/dev/null"), "a descriptor that is not the reactor's was closed");
                }
                finally
                {
                    reactor.Stop();
                    held.TrySetResult();
                    clients.ForEach(client => client.Dispose());
                    files.ForEach(file => file.Dispose());
                }
            }, skip);
        }
    }

    // What throws in the set-up of a connection, before it is in the reactor's table, faults the reactor: the kernel refusing
    // its buffer ring, whose group another connection's has, or its making, as when short of memory. A null in the pool
    // stands in for that.
    private static void RegisterFaultInSetup(Runner runner)
    {
        foreach (bool incremental in new[] { false, true })
        {
            runner.Test($"accept: a reactor that faults setting up a connection closes its socket, and those accepted behind it ({(incremental ? "incremental" : "shared ring")})", () =>
            {
                int port = TestServer.NextPort();
                using var accepted = new ManualResetEventSlim();
                var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int handlers = 0;
                Exception? fault = null;
                var clients = new List<Socket>();

                var reactor = new Reactor(0, Config(port, incremental))
                {
                    TcpHandle = connection =>
                    {
                        handlers++;
                        if (incremental)
                        {
                            FreeGidsOf(connection.Reactor)!.Push(BgidOf(connection));
                        }
                        else
                        {
                            PoolOf(connection.Reactor).Push(null!);
                        }
                        accepted.Set();
                        return held.Task;
                    },
                    OnFault = (_, e) => fault = e,
                };

                Thread thread = Start(reactor);
                try
                {
                    Connect(clients, port, 1);
                    Assert.True(accepted.Wait(5_000), "the first connection's handler never ran");

                    HoldWhile(reactor, () => Connect(clients, port, Waiting));
                    Assert.True(thread.Join(10_000), "the reactor did not end");
                    Assert.True(incremental ? fault?.Message.Contains("register pbuf_ring (inc)") is true : fault is NullReferenceException, $"it did not fault as meant to: {fault}");
                    Assert.Equal(1, handlers);
                    AssertAllEnded(clients);
                    AssertAccepted(clients[1..], all: true);
                }
                finally
                {
                    reactor.Stop();
                    held.TrySetResult();
                    clients.ForEach(client => client.Dispose());
                }
            }, skip: incremental && !TestServer.KernelAtLeast(6, 12));
        }
    }

    // Some before 6.8 lose the socket whose completion finds the queue full.
    private static bool KernelLosesOverflow => !TestServer.KernelAtLeast(6, 8);

    private static ServerConfig Config(int port, bool incremental = false, uint ringEntries = 256, int? extraPort = null, int maxConnections = 64) => new()
    {
        ReactorCount = 1,
        RingEntries = ringEntries,
        RecvBufferSize = 4096,
        RecvSlots = 64,
        Incremental = incremental ? new IncrementalOptions { MaxConnections = maxConnections, RecvSlots = 4 } : null,
        Tcp = new TcpOptions
        {
            Port = (ushort)port,
            ExtraPorts = extraPort is { } extra ? [(ushort)extra] : [],
            WriteSlabSize = 4096,
            PoolMax = 8,
            RecvQueueEntries = 64,
        },
    };

    // Returns once its listeners are open.
    private static Thread Start(Reactor reactor)
    {
        using var started = new ManualResetEventSlim();
        reactor.OnStart = _ => started.Set();
        var thread = new Thread(reactor.Run) { IsBackground = true };
        thread.Start();
        Assert.True(started.Wait(5_000), "the reactor never started");
        return thread;
    }

    // Runs work while the reactor is held in a post, so that all of it reaches the reactor in its next batch.
    private static void HoldWhile(Reactor reactor, Action work)
    {
        using var holding = new ManualResetEventSlim();
        var release = new ManualResetEventSlim();   // not disposed: the reactor may come to its wait after this has returned
        reactor.ScheduleOnReactor(_ =>
        {
            holding.Set();
            release.Wait(10_000);
        }, null);
        Assert.True(holding.Wait(5_000), "the reactor never ran the post");
        try
        {
            work();
        }
        finally
        {
            release.Set();
        }
    }

    private static void Connect(List<Socket> clients, int port, int count)
    {
        for (int i = 0; i < count; i++)
        {
            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            clients.Add(client);
            client.Connect(IPAddress.Loopback, port);
        }
    }

    private static void AssertAllEnded(List<Socket> clients)
    {
        SpinWait.SpinUntil(() => clients.TrueForAll(Ended), 2_000);
        int open = clients.Count(client => !Ended(client));
        Assert.True(open == 0, $"{open} of {clients.Count} clients are still connected to a reactor that has ended");
    }

    // A FIN or a reset: readable, with nothing to read.
    private static bool Ended(Socket client) => client.Poll(0, SelectMode.SelectRead) && client.Available == 0;

    // That the test tested something: a client the reactor had not accepted is ended by its listener's close, without this
    // fix too. All of them had been, or as many as its completion queue takes and one more.
    private static void AssertAccepted(List<Socket> clients, bool all)
    {
        int accepted = clients.Count(EndedByFin);
        Assert.True(all ? accepted == clients.Count : accepted > 0 && accepted < clients.Count, $"{accepted} of {clients.Count} clients had been accepted when the reactor ended");
    }

    // An accepted socket's close sends a FIN; a listener's close resets those still in its backlog.
    private static bool EndedByFin(Socket client)
    {
        try
        {
            return client.Receive(new byte[1]) == 0;
        }
        catch (SocketException)
        {
            return false;
        }
    }

    private static int FdOf(SafeFileHandle file) => (int)file.DangerousGetHandle();

    // What the number is open on, a socket by its inode: a number closed can be taken again at once.
    private static string? TargetOf(int fd) => new FileInfo($"/proc/self/fd/{fd}").LinkTarget;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeGids")]
    private static extern ref Stack<ushort>? FreeGidsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_pool")]
    private static extern ref Stack<TcpConnection> PoolOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "Bgid")]
    private static extern ref ushort BgidOf(TcpConnection connection);
}
