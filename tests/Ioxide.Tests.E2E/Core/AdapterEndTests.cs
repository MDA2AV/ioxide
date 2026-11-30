using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// What the adapters tell a writer at the end of a connection, and what they do with what it wrote last: a
/// <see cref="TcpConnectionStream"/> written to once the peer has gone (#674), directly and under an
/// <see cref="SslStream"/>, and bytes a <see cref="TcpConnectionPipeWriter"/> was given and never flushed when its pipe is
/// completed (#676).
/// </summary>
/// <remarks>
/// The connection drops a write and a flush made after the peer has gone, by design, and the pipe writer reports it as
/// <see cref="FlushResult.IsCompleted"/> (WriteContractTests). A Stream has no such result: its contract for a broken
/// connection is an exception, which is how a writer looping on a NetworkStream or an SslStream learns its client left.
/// The stream's FlushAsync stays quiet, as a NetworkStream's does: an SslStream's DisposeAsync awaits it when its inner
/// stream is left open.
///
/// Every handler ignores its first connection when that connection sends nothing and closes: TestServer proves a port
/// is listening by connecting and dropping.
/// </remarks>
internal static class AdapterEndTests
{
    private const int Writes = 1_000;

    // Config()'s write slab: a stream write larger than this is staged and flushed a slab at a time.
    private const int Slab = 4096;

    /// <summary>Far past what the server's socket and a peer reading nothing through a 4 KB window can hold.</summary>
    private const int UnreadBytes = 32 * 1024 * 1024;

    // How long a write waits on its send before the client resets: long past any send the kernel can take at once.
    private const int WaitedMs = 300;

    public static void Register(Runner runner)
    {
        runner.Test("stream: a write once the peer has gone fails, so a writer looping on it stops", () =>
        {
            Assert.Equal("write 0 threw IOException | a read then: 0", WriteToGonePeer(chunk: 1024));
        });

        runner.Test("stream: a write larger than the slab once the peer has gone fails too", () =>
        {
            Assert.Equal("write 0 threw IOException | a read then: 0", WriteToGonePeer(chunk: 16 * Slab));
        });

        runner.Test("stream: a write waiting on its send when the peer resets fails, and so does the next; a flush stays quiet and a read ends with 0", () =>
        {
            (long waited, string result) = WriteThroughReset();
            Assert.Equal($"write {waited} threw IOException | the next threw IOException | a flush: quiet | a read: 0", result);
        });

        foreach (bool leaveOpen in new[] { false, true })
        {
            runner.Test($"stream: under an SslStream, a write once the peer has gone fails and the SslStream's dispose stays quiet (inner stream {(leaveOpen ? "left open" : "disposed with it")})", () =>
            {
                Assert.Equal("write 0 threw IOException | dispose: quiet", SslWriteToGonePeer(leaveOpen));
            });
        }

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
    /// A handler that reads to the peer's close and then loops on writes of <paramref name="chunk"/> bytes, as an SSE or
    /// log-tail loop does: write until the stream says the client has gone. Says how the loop ended, and what a read
    /// gives after it.
    /// </summary>
    private static string WriteToGonePeer(int chunk)
    {
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var stream = new TcpConnectionStream(conn);
            bool real = false;
            try
            {
                var buffer = new byte[64];
                if (await stream.ReadAsync(buffer) == 0)
                {
                    return;   // the harness's listen probe
                }
                real = true;
                while (await stream.ReadAsync(buffer) > 0)
                {
                    // to the peer's close
                }

                var bytes = new byte[chunk];
                int written = 0;
                try
                {
                    for (; written < Writes; written++)
                    {
                        await stream.WriteAsync(bytes);
                    }
                    outcome.TrySetResult($"all {written} writes completed, the connection closed: {conn.IsClosed}");
                }
                catch (Exception e) when (e is IOException or ObjectDisposedException)
                {
                    outcome.TrySetResult($"write {written} threw {e.GetType().Name} | a read then: {await stream.ReadAsync(buffer)}");
                }
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                stream.Dispose();
                conn.DecRef();
            }
        }, Config()).Port;

        using (var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
        {
            client.Connect(IPAddress.Loopback, port);
            client.Send("go"u8);
        }   // and gone

        Assert.True(outcome.Task.Wait(10_000), "the handler never finished writing");
        return outcome.Task.Result;
    }

    /// <summary>
    /// A handler that answers the client's "go" with writes of a slab each to a client that reads none of them, so once
    /// its window and the server's socket are full a write waits on the kernel's send; the client resets the connection
    /// once one has waited <see cref="WaitedMs"/>. Returns the number of the write that waited, and how it ended and what
    /// the stream did after it.
    /// </summary>
    private static (long Waited, string Result) WriteThroughReset()
    {
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var progress = new long[2];   // writes begun, writes done

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var stream = new TcpConnectionStream(conn);
            bool real = false;
            try
            {
                var buffer = new byte[64];
                if (await stream.ReadAsync(buffer) == 0)
                {
                    return;   // the harness's listen probe
                }
                real = true;

                var chunk = new byte[Slab];
                long write = 0;
                try
                {
                    while (write < UnreadBytes / Slab)
                    {
                        Volatile.Write(ref progress[0], ++write);
                        await stream.WriteAsync(chunk);
                        Volatile.Write(ref progress[1], write);
                    }
                    outcome.TrySetResult($"all {write} writes completed, the connection closed: {conn.IsClosed}");
                }
                catch (IOException e)
                {
                    string next;
                    try
                    {
                        await stream.WriteAsync(chunk);
                        next = "completed";
                    }
                    catch (IOException again)
                    {
                        next = "threw " + again.GetType().Name;
                    }

                    string flush;
                    try
                    {
                        await stream.FlushAsync();
                        flush = "quiet";
                    }
                    catch (Exception failed)
                    {
                        flush = "threw " + failed.GetType().Name;
                    }

                    outcome.TrySetResult($"write {write} threw {e.GetType().Name} | the next {next} | a flush: {flush} | a read: {await stream.ReadAsync(buffer)}");
                }
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                stream.Dispose();
                conn.DecRef();
            }
        }, Config()).Port;

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            ReceiveBufferSize = 4096,   // before the connect, so the window the server sees is small
        };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);

        // The write in flight, by its number, and since when. Read begun first: a write that ends in between reads as
        // none in flight, which only puts the reset off.
        long waiting = 0;
        var since = Stopwatch.StartNew();
        while (!outcome.Task.IsCompleted)
        {
            long begun = Volatile.Read(ref progress[0]);
            long inFlight = begun > Volatile.Read(ref progress[1]) ? begun : 0;
            if (inFlight != waiting)
            {
                waiting = inFlight;
                since.Restart();
            }
            else if (waiting != 0 && since.ElapsedMilliseconds >= WaitedMs)
            {
                break;
            }
            Thread.Sleep(10);
        }

        client.LingerState = new LingerOption(true, 0);
        client.Close();   // a reset: the send that waits fails
        Assert.True(outcome.Task.Wait(10_000), "the handler never reported");

        string result = outcome.Task.Result;
        if (waiting == 0)
        {
            throw new SkipException($"no write waited on its send: {result}");
        }
        return (waiting, result);
    }

    /// <summary>
    /// An SslStream on the stream, as Playground/Tls/SslStream has it: the handler says "ready" once its handshake is
    /// done, reads the client's "go" and on to its close, loops on writes, then disposes the SslStream as an
    /// <c>await using</c> would. Says how the loop ended and how the dispose went.
    /// </summary>
    /// <remarks>
    /// The client closes only once it has read "ready". A TLS 1.3 server sends its session tickets as its handshake ends,
    /// and a client that has closed by then fails that handshake, now that the stream's writes report the close.
    /// </remarks>
    private static string SslWriteToGonePeer(bool leaveInnerStreamOpen)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        X509Certificate2 certificate = X509Certificate2.CreateFromPemFile(certPath, keyPath);
        certificate = X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pfx), null);

        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        string? handshakeFailed = null;   // the listen probe's, unless the test's own client failed too

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var stream = new TcpConnectionStream(conn);
            var ssl = new SslStream(stream, leaveInnerStreamOpen);
            bool real = false;
            try
            {
                await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificate = certificate });
                real = true;   // the harness's listen probe never gets this far
                await ssl.WriteAsync("ready"u8.ToArray());

                var buffer = new byte[64];
                while (await ssl.ReadAsync(buffer) > 0)
                {
                    // the client's "go", and on to its close
                }

                var chunk = new byte[1024];
                int written = 0;
                string loop;
                try
                {
                    for (; written < Writes; written++)
                    {
                        await ssl.WriteAsync(chunk);
                    }
                    loop = $"all {written} writes completed, the connection closed: {conn.IsClosed}";
                }
                catch (IOException e)
                {
                    loop = $"write {written} threw {e.GetType().Name}";
                }

                string dispose;
                try
                {
                    await ssl.DisposeAsync();
                    dispose = "quiet";
                }
                catch (Exception e)
                {
                    dispose = $"threw {e.GetType().Name}: {e.Message}";
                }
                outcome.TrySetResult($"{loop} | dispose: {dispose}");
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            catch (Exception e)
            {
                handshakeFailed = $"{e.GetType().Name}: {e.Message}";
            }
            finally
            {
                ssl.Dispose();
                stream.Dispose();
                conn.DecRef();
            }
        }, Config()).Port;

        using (var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 10_000 })
        {
            socket.Connect(IPAddress.Loopback, port);
            using var client = new SslStream(new NetworkStream(socket, ownsSocket: false), leaveInnerStreamOpen: false, (_, _, _, _) => true);
            client.AuthenticateAsClient("localhost");
            client.Write("go"u8);

            var ready = new byte[5];
            client.ReadExactly(ready);   // the server's handshake is over, its session tickets read
            Assert.Equal("ready", Encoding.ASCII.GetString(ready));
        }   // and gone

        Assert.True(outcome.Task.Wait(10_000), $"the handler never finished; the last handshake that failed: {handshakeFailed ?? "none"}");
        return outcome.Task.Result;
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
        Tcp = new TcpOptions { WriteSlabSize = Slab, PoolMax = 8, RecvQueueEntries = 64 },
    };
}
