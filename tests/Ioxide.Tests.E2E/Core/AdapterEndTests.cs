using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// What a pipe adapter does with what was written last: bytes a <see cref="TcpConnectionPipeWriter"/> was given and never
/// flushed when its pipe is completed (#676).
/// </summary>
/// <remarks>
/// Every handler ignores its first connection when that connection sends nothing and closes: TestServer proves a port
/// is listening by connecting and dropping.
/// </remarks>
internal static class AdapterEndTests
{
    public static void Register(Runner runner)
    {
        runner.Pending("pipe: bytes the writer was given and never flushed reach the peer when the pipe is completed, as over TLS", () =>
        {
            Assert.Equal("hello", ServeAndComplete(flushFirst: false));
        }, because: "#676: TcpConnectionPipeWriter.Complete only sets a flag (TcpConnectionPipeWriter.cs:93) and the plain dual pipe has no disposal; "
                  + "TlsConnectionDualPipe.DisposeAsync flushes what is left (TlsConnectionDualPipe.cs:124-125)",
           failsWith: "expected [hello], got []");

        runner.Test("pipe: control: the same bytes flushed before the pipe is completed reach the peer", () =>
        {
            Assert.Equal("hello", ServeAndComplete(flushFirst: true));
        });
    }

    /// <summary>
    /// A handler that answers the client's "go" with "hello" through a dual pipe, flushed or not, and then tears the pipe
    /// down the way a framework does for any pipe (GenHTTP's TcpDriver.CloseAsync): both halves completed, the pipe
    /// disposed when it can be, the connection let go. Returns everything the client read up to the server's FIN.
    /// </summary>
    private static string ServeAndComplete(bool flushFirst)
    {
        int port = TestServer.StartConfigured(async (_, conn) =>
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
                conn.DecRef();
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
