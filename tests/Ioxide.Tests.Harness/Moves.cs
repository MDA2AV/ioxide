using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// What tests over one reactor or several share: running code on a reactor, holding one, connecting clients, and reading
/// what a reactor or a connection keeps to itself.
/// </summary>
public static class Moves
{
    /// <summary>Runs on a reactor, in one of its passes, and waits for it.</summary>
    public static void On(Reactor reactor, Action body)
    {
        using var done = new ManualResetEventSlim();
        Exception? failure = null;
        reactor.ScheduleOnReactor(_ =>
        {
            try
            {
                body();
            }
            catch (Exception e)
            {
                failure = e;
            }
            done.Set();
        }, null);
        Assert.True(done.Wait(10_000), $"reactor {reactor.ShardIndex} never ran what was posted to it");
        if (failure is not null)
        {
            throw failure;
        }
    }

    /// <summary>
    /// Holds a reactor inside a callback until disposed: what is posted to it stays posted. For 30 s at most, so a test
    /// that fails before it lets go doesn't hold the reactor, and with it the suite, for good.
    /// </summary>
    public static Held Hold(Reactor reactor)
    {
        var held = new Held();
        reactor.ScheduleOnReactor(_ =>
        {
            held.Holding.Set();
            held.Released.Wait(30_000);
        }, null);
        Assert.True(held.Holding.Wait(5_000), $"reactor {reactor.ShardIndex} never got to being held");
        return held;
    }

    public sealed class Held : IDisposable
    {
        internal readonly ManualResetEventSlim Holding = new();
        internal readonly ManualResetEventSlim Released = new();

        public void Dispose() => Released.Set();
    }

    public static Socket Connect(int port, int receiveTimeoutMs = 10_000)
    {
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true, ReceiveTimeout = receiveTimeoutMs };
        client.Connect(IPAddress.Loopback, port);
        return client;
    }

    /// <summary>The connections in a reactor's table. On its thread, or while nothing can change it.</summary>
    public static TcpConnection[] ConnectionsOf(Reactor reactor)
        => SlotsOf(reactor).Take(SlotsUsedOf(reactor)).Where(conn => conn is not null).ToArray()!;

    /// <summary>Accepted by a reactor and not recycled yet.</summary>
    public static int LiveOn(Reactor reactor) => TcpLiveOf(reactor);

    /// <summary>Group ids a reactor has left (incremental mode).</summary>
    public static int RoomOn(Reactor reactor) => FreeGidCountOf(reactor);

    /// <summary>The slots a reactor has handed out at some time.</summary>
    public static int SlotsOn(Reactor reactor) => SlotsUsedOf(reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "Slot")]
    public static extern ref int SlotOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_generation")]
    public static extern ref int GenerationOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_ReadParked")]
    public static extern bool ReadParkedOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_FlushOutstanding")]
    public static extern bool FlushOutstandingOf(TcpConnection conn);

    /// <summary>Whether the connection's write side is shut down, its FIN made, or a teardown suppressed it.</summary>
    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_WriteShutdownDone")]
    public static extern bool WriteShutdownDoneOf(TcpConnection conn);

    /// <summary>The FIN is made, deferred behind a flush, or suppressed by a teardown: the end of the writing is decided.</summary>
    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_WriteSideEnded")]
    public static extern bool WriteSideEndedOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slots")]
    private static extern ref TcpConnection?[] SlotsOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_slotsUsed")]
    private static extern ref int SlotsUsedOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_TcpLive")]
    private static extern int TcpLiveOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_freeGidCount")]
    private static extern ref int FreeGidCountOf(Reactor reactor);
}
