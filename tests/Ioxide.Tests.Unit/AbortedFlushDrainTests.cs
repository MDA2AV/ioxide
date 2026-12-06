using System.Runtime.CompilerServices;
using ioxide;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A flush from another thread that raced an abort: its closed check ran before the abort, and its arm came after the
/// abort's MarkClosed, which found nothing armed to let go. The reactor's flush queue then finds it armed on an aborted
/// connection, and lets it go unsent: its caller as closed, its bytes dropped. The race itself is a few instructions
/// wide, so the state it leaves is set up here, on a reactor that never runs, and the queue drained by hand.
/// </summary>
internal static class AbortedFlushDrainTests
{
    public static void Register(Runner runner)
    {
        runner.Test("abort: a flush armed after the abort and queued is let go by the queue's drain, unsent: its caller released, its bytes dropped, nothing submitted", () =>
        {
            var reactor = new Reactor(0, new ServerConfig { ReactorCount = 1, Tcp = new TcpOptions(), Udp = null });
            var conn = new TcpConnection(reactor, -1, 64 * 1024, 8);   // fd -1: nothing here touches a socket
            Track(reactor, conn);
            conn.InitRefs();
            try
            {
                conn.Aborted = true;   // as TcpAbort leaves it
                conn.MarkClosed();     // with nothing armed yet

                // The racing flush: its guard taken and its bytes staged before the abort, armed and queued after it.
                conn.Write(new byte[1000]);
                FlushInProgressOf(conn) = 1;
                var listener = new Listener();
                FlushListenerOf(conn) = listener;
                FlushArmedOf(conn) = 1;
                Assert.True(FlushQOf(reactor).TryEnqueue(((ulong)(ushort)conn.TagGen << 32) | (uint)conn.Slot), "the queue took nothing");

                try
                {
                    DrainFlushQ(reactor);   // this reactor has no ring: a send submitted would throw
                }
                catch (NullReferenceException)
                {
                    throw new Exception("the drain submitted it");
                }

                Assert.Equal(1, listener.Done);
                Assert.Equal(0, FlushArmedOf(conn));
                Assert.True(!conn.FlushOutstanding, "the flush still holds its in-progress guard");
                Assert.Equal(0, conn.WriteTail);   // its bytes dropped
            }
            finally
            {
                conn.Dispose();
            }
        });

        // An entry that reaches the drain after the abort for a flush the kernel already has: claimed by another look, an
        // arrival's or an earlier entry's. Left alone: its send goes on, its guard held and its bytes kept.
        runner.Test("abort: an entry the queue's drain finds after the abort, for a flush the kernel already has, leaves that send alone: its guard held, its bytes kept", () =>
        {
            var reactor = new Reactor(0, new ServerConfig { ReactorCount = 1, Tcp = new TcpOptions(), Udp = null });
            var conn = new TcpConnection(reactor, -1, 64 * 1024, 8);
            Track(reactor, conn);
            conn.InitRefs();
            try
            {
                conn.Write(new byte[1000]);
                FlushInProgressOf(conn) = 1;
                var listener = new Listener();
                FlushListenerOf(conn) = listener;
                FlushArmedOf(conn) = 2;   // with the kernel
                conn.WriteInFlight = 1000;
                conn.Aborted = true;
                conn.MarkClosed();

                Assert.True(FlushQOf(reactor).TryEnqueue(((ulong)(ushort)conn.TagGen << 32) | (uint)conn.Slot), "the queue took nothing");
                DrainFlushQ(reactor);

                Assert.Equal("armed 2, guard held True, signalled 0, staged 1000, in flight 1000",
                    $"armed {FlushArmedOf(conn)}, guard held {conn.FlushOutstanding}, signalled {listener.Done}, staged {conn.WriteTail}, in flight {conn.WriteInFlight}");
            }
            finally
            {
                conn.Dispose();
            }
        });
    }

    private sealed class Listener : IFlushListener
    {
        public int Done;

        public void OnParking()
        {
        }

        public void OnFlushDone() => Done++;
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "Track")]
    private static extern void Track(Reactor reactor, TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "DrainFlushQ")]
    private static extern void DrainFlushQ(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushQ")]
    private static extern ref Mpsc<ulong> FlushQOf(Reactor reactor);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushInProgress")]
    private static extern ref int FlushInProgressOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushArmed")]
    private static extern ref int FlushArmedOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_flushListener")]
    private static extern ref IFlushListener? FlushListenerOf(TcpConnection conn);
}
