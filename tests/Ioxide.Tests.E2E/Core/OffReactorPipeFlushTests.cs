using System.IO.Pipelines;
using System.Net.Sockets;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpConnectionDualPipe"/>'s writer flushed from another thread while its reactor is busy, then cancelled or
/// completed before the reactor gets to the flush.
/// </summary>
internal static class OffReactorPipeFlushTests
{
    public static void Register(Runner runner)
    {
        runner.Test("pipe: a flush asked for from another thread, then cancelled, ends, and the cancel aborts the connection (its reactor held)", () =>
            FlushFromAnotherThread(complete: false));
        runner.Test("pipe: a flush asked for from another thread, then the writer completed, is told the writer is complete once sent (its reactor held)", () =>
            FlushFromAnotherThread(complete: true));
    }

    private static void FlushFromAnotherThread(bool complete)
    {
        TcpConnectionDualPipe? pipe = null;
        using var fleet = new MoveFleet(1, async conn =>
        {
            TcpConnectionDualPipe own = pipe = new TcpConnectionDualPipe(conn);
            while (!(await own.Input.ReadAsync()).IsCompleted)
            {
            }
        });
        (Socket client, TcpConnection conn) = fleet.Connect();
        Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");

        Task<FlushResult> first;
        using (Moves.Hold(fleet.A))
        {
            first = pipe!.Output.WriteAsync("push"u8.ToArray()).AsTask();   // from the test's thread, which is no reactor's
            Assert.True(SpinWait.SpinUntil(() => Moves.FlushOutstandingOf(conn), 5_000),
                $"the flush was never asked for: the write is {first.Status} {first.Exception?.GetBaseException()}");
            Thread.Sleep(20);
            Assert.True(!first.IsCompleted, "the flush completed while nobody could send it");
            if (complete)
            {
                pipe.Output.Complete();
            }
            else
            {
                pipe.Output.CancelPendingFlush();
            }
        }

        Assert.True(first.Wait(5_000), "the flush never completed");
        if (complete)
        {
            Assert.Equal("push", MoveFleet.Receive(client, 4));
            Assert.True(first.Result.IsCompleted, "a flush pending when the writer was completed reported it open");
            return;
        }

        // The cancel aborts the connection: the client reads what was flushed, then the FIN, and the connection is let go
        // once the client closes too. The abort drains the flush queue first, so the client reads "push".
        Assert.Equal("push", ReadToEnd(client));
        client.Shutdown(SocketShutdown.Both);

        // Its handler's read saw the end, and the connection was let go: the writer is past its life now.
        Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(fleet.A) == 0, 5_000),
            $"the connection was never let go: read parked {Moves.ReadParkedOf(conn)}, closed {conn.IsClosed}");
    }

    // Everything the client reads until the connection ends, which it must within 5 s.
    private static string ReadToEnd(Socket client)
    {
        client.ReceiveTimeout = 5_000;
        var got = new MemoryStream();
        var buffer = new byte[64];
        try
        {
            int n;
            while ((n = client.Receive(buffer)) > 0)
            {
                got.Write(buffer, 0, n);
            }
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionReset)
        {
            // ended by a reset
        }
        catch (SocketException e) when (e.SocketErrorCode is SocketError.TimedOut or SocketError.WouldBlock)
        {
            return Encoding.ASCII.GetString(got.ToArray()) + " (still open)";
        }
        return Encoding.ASCII.GetString(got.ToArray());
    }
}
