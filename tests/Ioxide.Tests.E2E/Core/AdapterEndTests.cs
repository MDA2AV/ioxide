using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// What a pipe adapter does with what was written last: bytes a <see cref="TcpConnectionPipeWriter"/> was given and never
/// flushed when its pipe is completed (#676). Completed from another thread, its end is posted to the reactor, behind
/// whatever was asked of the connection before it: an abort asked for first runs first, and the bytes go unsent.
/// </summary>
/// <remarks>
/// Every handler ignores its first connection when that connection sends nothing and closes: TestServer proves a port
/// is listening by connecting and dropping.
/// </remarks>
internal static class AdapterEndTests
{
    public static void Register(Runner runner)
    {
        // #676: completing the writer sends what was written and not flushed, then the FIN.
        runner.Test("pipe: bytes the writer was given and never flushed reach the peer when the pipe is completed, as over TLS", () =>
        {
            Assert.Equal("hello", ServeAndComplete(flushFirst: false));
        });

        runner.Test("pipe: control: the same bytes flushed before the pipe is completed reach the peer", () =>
        {
            Assert.Equal("hello", ServeAndComplete(flushFirst: true));
        });

        // From another thread, while the reactor is busy: what the test asks of the connection is posted, and run in that
        // order once the reactor is back.
        runner.Test("pipe: bytes written and not flushed, then the writer completed from another thread while its reactor is busy: the peer gets them, then the FIN", () =>
            Assert.Equal("push", EndedFromAnotherThread((_, pipe) => pipe.Output.Complete())));

        runner.Test("pipe: bytes written and not flushed, then the writer completed and its flush cancelled from another thread while its reactor is busy: the peer gets them, then the FIN", () =>
            Assert.Equal("push", EndedFromAnotherThread((_, pipe) =>
            {
                pipe.Output.Complete();
                pipe.Output.CancelPendingFlush();
            })));

        runner.Test("pipe: bytes written and not flushed, then the connection aborted and the writer completed from another thread while its reactor is busy: the abort runs first, and the peer gets the FIN alone", () =>
            Assert.Equal("", EndedFromAnotherThread((conn, pipe) =>
            {
                conn.Abort();
                pipe.Output.Complete();
            })));

        runner.Test("pipe: bytes written and not flushed, then its flush cancelled and the writer completed from another thread while its reactor is busy: the cancel's abort runs first, and the peer gets the FIN alone", () =>
            Assert.Equal("", EndedFromAnotherThread((_, pipe) =>
            {
                pipe.Output.CancelPendingFlush();
                pipe.Output.Complete();
            })));

        runner.Test("pipe: bytes written and not flushed, then its read cancelled and the writer completed from another thread while its reactor is busy: the cancel's abort runs first, and the peer gets the FIN alone", () =>
            Assert.Equal("", EndedFromAnotherThread((_, pipe) =>
            {
                pipe.Input.CancelPendingRead();
                pipe.Output.Complete();
            })));
    }

    /// <summary>
    /// "push" written to a dual pipe from the test's thread and not flushed, and then <paramref name="end"/> from there, with
    /// the reactor held, while the connection's handler waits in a read. Returns everything the client read until the
    /// connection ended: "(reset)" after it if it was reset, "(still open)" if it had not ended 5 s on.
    /// </summary>
    private static string EndedFromAnotherThread(Action<TcpConnection, TcpConnectionDualPipe> end)
    {
        TcpConnectionDualPipe? pipe = null;
        using var fleet = new MoveFleet(1, async conn =>
        {
            TcpConnectionDualPipe own = pipe = new TcpConnectionDualPipe(conn);
            ReadResult read;
            do
            {
                read = await own.Input.ReadAsync();
                own.Input.AdvanceTo(read.Buffer.End);
            }
            while (!read.IsCompleted);
        });
        (Socket client, TcpConnection conn) = fleet.Connect();
        Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");

        using (Moves.Hold(fleet.A))
        {
            pipe!.Output.Write("push"u8);
            end(conn, pipe);
        }
        return ReadToEnd(client);
    }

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
            return Encoding.ASCII.GetString(got.ToArray()) + " (reset)";
        }
        catch (SocketException e) when (e.SocketErrorCode is SocketError.TimedOut or SocketError.WouldBlock)
        {
            return Encoding.ASCII.GetString(got.ToArray()) + " (still open)";
        }
        return Encoding.ASCII.GetString(got.ToArray());
    }

    /// <summary>
    /// A handler that answers the client's "go" with "hello" through a dual pipe, flushed or not, and then tears the pipe
    /// down the way a framework does for any pipe (GenHTTP's TcpDriver.CloseAsync): both halves completed, the pipe
    /// disposed when it can be, the connection let go. Returns everything the client read up to the server's FIN.
    /// </summary>
    private static string ServeAndComplete(bool flushFirst)
    {
        int port = TestServer.StartConfigured(async conn =>
        {
            IDuplexPipe pipe = new TcpConnectionDualPipe(conn);
            try
            {
                ReadResult first = await pipe.Input.ReadAsync();
                pipe.Input.AdvanceTo(first.Buffer.End);
                if (first.Buffer.IsEmpty && first.IsCompleted)
                {
                    return;   // the harness's listen probe
                }

                pipe.Output.Write("hello"u8);
                if (flushFirst)
                {
                    await pipe.Output.FlushAsync();
                }
            }
            finally
            {
                await pipe.Input.CompleteAsync();
                await pipe.Output.CompleteAsync();
                if (pipe is IAsyncDisposable disposable)   // a TlsConnectionDualPipe; the plain one is not
                {
                    await disposable.DisposeAsync();
                }
            }
        }, Config()).Port;

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 10_000 };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);

        var received = new MemoryStream();
        var buffer = new byte[256];
        int n;
        while ((n = client.Receive(buffer)) > 0)
        {
            received.Write(buffer, 0, n);
        }
        return Encoding.ASCII.GetString(received.ToArray());
    }

    private static ServerConfig Config() => new()
    {
        RecvBufferSize = 4096, RecvSlots = 64,
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
    };
}
