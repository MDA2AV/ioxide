using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Connections whose handler waits in a read and leaves the writing to others: a flush asked for from the thread pool goes
/// to the connection's reactor through its flush queue, which wakes it, and is sent at once.
/// </summary>
internal static class OffReactorFlushTests
{
    // How long a flush may take that takes none.
    private const int FlushedWithinMs = 2_000;

    // All of them take well under a second. Each waiting for the reactor's next tick (Reactor.TickMs), as a flush that never
    // woke its reactor does, they take over a minute.
    private const int AllWithinMs = 20_000;

    public static void Register(Runner runner)
    {
        runner.Test("flush: sixteen connections on three reactors, pushed to 500 times each from the thread pool while their handlers wait in a read, get every push, each flush done within 2 s and all within 20 s", () =>
        {
            const int Pushes = 500;
            using var fleet = new MoveFleet(3, ReadOnly);
            (Socket Client, TcpConnection Conn)[] all = Enumerable.Range(0, 16).Select(i => fleet.Connect(fleet.Reactors[i % 3])).ToArray();
            int received = 0;
            Task[] pushing = all.Select(pair => Task.Run(async () =>
            {
                for (int i = 0; i < Pushes; i++)
                {
                    await Say(pair.Conn, "push").WaitAsync(TimeSpan.FromMilliseconds(FlushedWithinMs));
                    await LeaveReactor();   // the flush completed on the reactor, and the next is asked for from the pool
                    Assert.Equal("push", MoveFleet.Receive(pair.Client, 4));
                    Interlocked.Increment(ref received);
                }
            })).ToArray();
            Assert.True(Task.WaitAll(pushing, AllWithinMs), $"{Volatile.Read(ref received)} of {all.Length * Pushes} pushes arrived in {AllWithinMs / 1000} s");
        });
    }

    private static async Task Say(TcpConnection conn, string text)
    {
        conn.Write(Encoding.ASCII.GetBytes(text));
        await conn.FlushAsync();
    }

    private static ConfiguredTaskAwaitable LeaveReactor() => Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

    // Waits in reads, and leaves the writing to others.
    private static async Task ReadOnly(TcpConnection conn)
    {
        while ((await MoveFleet.ReadText(conn)).Length > 0)
        {
        }
    }
}
