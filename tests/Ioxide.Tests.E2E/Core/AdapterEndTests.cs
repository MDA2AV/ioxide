using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// What the adapters tell a writer at the end of a connection, and what they do with what it wrote last: a
/// <see cref="TcpConnectionStream"/> written to once its peer has gone (#674), directly and under an
/// <see cref="SslStream"/>, and bytes a <see cref="TcpConnectionPipeWriter"/> was given and never flushed when its pipe is
/// completed (#676).
/// </summary>
/// <remarks>
/// The connection gives up a write made after its peer has gone, by design, and the pipe writer reports it as
/// <see cref="FlushResult.IsCompleted"/> (WriteContractTests). A Stream has no such result: its contract for a broken
/// connection is an exception, which is how a writer looping on a NetworkStream or an SslStream learns its client left.
/// The stream keeps a NetworkStream's: a write whose bytes were given up fails, except the first past the peer's FIN,
/// which a NetworkStream's kernel still takes; a write whose bytes the kernel had completes; and FlushAsync stays quiet,
/// as an SslStream's DisposeAsync awaits it when its inner stream is left open.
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
        RegisterGone(runner);
        RegisterInFlight(runner);
        RegisterRaces(runner);
        RegisterSsl(runner);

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

    // Writes made once the peer has gone, by its FIN or by a reset.
    private static void RegisterGone(Runner runner)
    {
        // #674: a writer looping until a write throws never stopped.
        runner.Test("stream: a writer looping on the stream stops once its peer has gone: the first write past the peer's FIN passes, the next fails", () =>
        {
            Assert.Equal("write 1 threw IOException | a read then: 0", WriteToGonePeer(chunk: 1024, reset: false));
        });

        runner.Test("stream: after a reset the first write fails", () =>
        {
            Assert.Equal("write 0 threw IOException | a read then: 0", WriteToGonePeer(chunk: 1024, reset: true));
        });

        runner.Test("stream: a write larger than the slab passes the peer's FIN as one write, and the next fails", () =>
        {
            Assert.Equal("write 1 threw IOException | a read then: 0", WriteToGonePeer(chunk: 16 * Slab, reset: false));
        });

        runner.Test("stream: a write larger than the slab fails at once after a reset", () =>
        {
            Assert.Equal("write 0 threw IOException | a read then: 0", WriteToGonePeer(chunk: 16 * Slab, reset: true));
        });
    }

    // A write waiting on its send when the peer resets.
    private static void RegisterInFlight(Runner runner)
    {
        runner.Test("stream: a write waiting on its send when the peer resets fails, and so does the next; a flush stays quiet and a read ends with 0", () =>
        {
            (long waited, string result) = WriteThroughReset(chunk: Slab);
            Assert.Equal($"write {waited} threw IOException | the next threw IOException | a flush: quiet | a read: 0", result);
        });

        // A FIN while a write is with the kernel closes the connection, but the send goes on (#250): the write completes
        // whole, and the client, reading on as a half-closed peer does, gets it and nothing after (#164). The reactor can
        // see the FIN a write or two after the client sent it, so the count is anchored on what the client read: every
        // write it got whole completed, the next passed the FIN, and the one after failed.
        runner.Test("stream: a write whose bytes all go out completes, though the peer's FIN closed the connection while it was with the kernel; the next passes the FIN, the one after fails", () =>
        {
            (long waited, long read, string result) = WriteThroughFin();
            Assert.Equal($"write {read + 2} threw IOException | the client read {read} writes and then the end", result);
            Assert.True(read >= waited, $"write {waited}, which waited on its send when the client's FIN came, never reached it: it read {read}");
        });

        runner.Test("stream: a write larger than the slab, waiting on its send when the peer resets, fails, and so does the next", () =>
        {
            (long waited, string result) = WriteThroughReset(chunk: 4 * Slab);
            Assert.Equal($"write {waited} threw IOException | the next threw IOException | a flush: quiet | a read: 0", result);
        });

        // A zero-copy write waits until the kernel lets go of its bytes, which the reset makes it do: they were the kernel's,
        // as a NetworkStream's are once its write returns, so it completes, and the next fails.
        runner.Test("stream: under ZeroCopySend, a write waiting when the peer resets had its bytes with the kernel and completes, and the next fails", () =>
        {
            (long waited, string result) = WriteThroughReset(chunk: Slab, zeroCopy: true);
            Assert.Equal($"write {waited + 1} threw IOException | the next threw IOException | a flush: quiet | a read: 0", result);
        }, skip: !TestServer.KernelAtLeast(6, 0));
    }

    // Writes racing the peer's leaving, and leaving under moves.
    private static void RegisterRaces(Runner runner)
    {
        foreach (bool onPool in new[] { false, true })
        {
            runner.Test($"stream: writes racing the peer's close or reset end with an IOException, never a hang or another error ({(onPool ? "each write from the thread pool" : "writes on the reactor")})", () =>
            {
                (string tally, bool allGood) = WritesRacingTheClose(clients: 240, onPool);
                Assert.True(allGood, tally);
            });
        }

        runner.Test("stream: under Rebalance moves, a duplex stream whose peer leaves mid-write ends its write loop with an IOException, and none throws early", () =>
        {
            (string tally, bool allGood) = StreamsLeavingWhileMoved(clients: 48);
            Assert.True(allGood, tally);
        });
    }

    private static void RegisterSsl(Runner runner)
    {
        foreach (bool leaveOpen in new[] { false, true })
        {
            runner.Test($"stream: under an SslStream, the second write after the peer's FIN fails and the SslStream's dispose stays quiet (inner stream {(leaveOpen ? "left open" : "disposed with it")})", () =>
            {
                Assert.Equal("write 1 threw IOException | dispose: quiet", SslWriteToGonePeer(leaveOpen));
            });
        }

        // The TLS 1.3 server writes its session tickets, in one write, after the client's Finished: a client that sent and
        // closed at once has closed by then, and its FIN lets that write past, so the server reads what it sent.
        foreach (bool send in new[] { true, false })
        {
            runner.Test(send
                ? "stream: under an SslStream, a TLS 1.3 client that sends and closes before the server writes its session tickets: the handshake completes and the server reads what was sent"
                : "stream: under an SslStream, a TLS 1.3 client that handshakes and closes before the server writes its session tickets: the handshake completes and the server's read gives 0", () =>
            {
                Assert.Equal(send ? "handshake ok, read [go]" : "handshake ok, read []", TlsCloseBeforeTickets(send));
            });
        }
    }

    /// <summary>
    /// A handler that reads to the peer's close - its FIN, or a reset once the handler has read what it sent - and then
    /// loops on writes of <paramref name="chunk"/> bytes, as an SSE or log-tail loop does: write until the stream says the
    /// client has gone. Says how the loop ended, and what a read gives after it.
    /// </summary>
    private static string WriteToGonePeer(int chunk, bool reset)
    {
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var asked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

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
                asked.TrySetResult();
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
            if (reset)
            {
                Assert.True(asked.Task.Wait(10_000), "the handler never read what the client sent");
                client.LingerState = new LingerOption(true, 0);
            }
        }   // and gone: a FIN, or a reset

        Assert.True(outcome.Task.Wait(10_000), "the handler never finished writing");
        return outcome.Task.Result;
    }

    /// <summary>
    /// A handler that answers the client's "go" with writes of <paramref name="chunk"/> bytes each to a client that reads
    /// none of them, so once its window and the server's socket are full a write waits on the kernel's send; the client
    /// resets the connection once one has waited <see cref="WaitedMs"/>. Returns the number of the write that waited, and
    /// which write threw and what the stream did after it.
    /// </summary>
    private static (long Waited, string Result) WriteThroughReset(int chunk, bool zeroCopy = false)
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

                var bytes = new byte[chunk];
                long write = 0;
                try
                {
                    while (write < UnreadBytes / chunk)
                    {
                        Volatile.Write(ref progress[0], ++write);
                        await stream.WriteAsync(bytes);
                        Volatile.Write(ref progress[1], write);
                    }
                    outcome.TrySetResult($"all {write} writes completed, the connection closed: {conn.IsClosed}");
                }
                catch (IOException e)
                {
                    string next;
                    try
                    {
                        await stream.WriteAsync(bytes);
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
        }, Config(zeroCopy)).Port;

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            ReceiveBufferSize = 4096,   // before the connect, so the window the server sees is small
        };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);

        long waiting = WaitForAWaitingWrite(progress, outcome.Task);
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
    /// <see cref="WriteThroughReset"/>'s handler and client, but once a write has waited the client shuts its sending
    /// side (a FIN, nothing reset) and reads everything to the end. Returns the number of the write that waited, how many
    /// writes' worth the client read, and which write threw and how much the client read.
    /// </summary>
    private static (long Waited, long Read, string Result) WriteThroughFin()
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

                var bytes = new byte[Slab];
                long write = 0;
                try
                {
                    while (write < UnreadBytes / Slab)
                    {
                        Volatile.Write(ref progress[0], ++write);
                        await stream.WriteAsync(bytes);
                        Volatile.Write(ref progress[1], write);
                    }
                    outcome.TrySetResult($"all {write} writes completed, the connection closed: {conn.IsClosed}");
                }
                catch (IOException e)
                {
                    outcome.TrySetResult($"write {write} threw {e.GetType().Name}");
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
            ReceiveTimeout = 10_000,
        };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);

        long waiting = WaitForAWaitingWrite(progress, outcome.Task);
        client.Shutdown(SocketShutdown.Send);   // a FIN: done sending, still reading

        long received = 0;
        var buffer = new byte[64 * 1024];
        string end;
        try
        {
            int n;
            while ((n = client.Receive(buffer)) > 0)
            {
                received += n;
            }
            end = "the end";
        }
        catch (SocketException e)
        {
            end = e.SocketErrorCode.ToString();
        }
        Assert.True(outcome.Task.Wait(10_000), "the handler never reported");

        string result = outcome.Task.Result;
        if (waiting == 0)
        {
            throw new SkipException($"no write waited on its send: {result}");
        }
        string read = received % Slab == 0 ? $"{received / Slab} writes" : $"{received} bytes";
        return (waiting, received / Slab, $"{result} | the client read {read} and then {end}");
    }

    // The write in flight, by its number, once it has waited WaitedMs: then its send is with the kernel, waiting on a
    // window the client keeps shut. Read begun first: a write that ends in between reads as none in flight, which only
    // puts the wait off. 0 if the handler ended first.
    private static long WaitForAWaitingWrite(long[] progress, Task handlerDone)
    {
        long waiting = 0;
        var since = Stopwatch.StartNew();
        while (!handlerDone.IsCompleted)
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
                return waiting;
            }
            Thread.Sleep(10);
        }
        return 0;
    }

    /// <summary>
    /// Clients that read a random amount of what the server writes, and then leave in one of three ways: closing with the
    /// server's bytes unread (the kernel resets), resetting, or sending a FIN, reading on a moment and closing. Each
    /// handler writes until a write throws, from the reactor or each write from the thread pool; then writes once more,
    /// flushes and reads. Every handler is to end the same way, and no client is to see the server end before it left.
    /// </summary>
    private static (string Tally, bool AllGood) WritesRacingTheClose(int clients, bool onPool)
    {
        const long Cap = 300_000;   // 300 MB of 1 KiB writes: far past what any client here reads before it leaves
        var outcomes = new ConcurrentQueue<string>();
        using var done = new CountdownEvent(clients);

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var stream = new TcpConnectionStream(conn);
            bool real = false;
            string result = "?";
            try
            {
                var buffer = new byte[64];
                if (await stream.ReadAsync(buffer) == 0)
                {
                    return;   // the harness's listen probe
                }
                real = true;

                var chunk = new byte[1024];
                long written = 0;
                try
                {
                    for (; written < Cap; written++)
                    {
                        if (onPool)
                        {
                            await Task.Yield();   // no context on the reactor: this write is made on a pool thread
                        }
                        await stream.WriteAsync(chunk);
                    }
                    result = $"never stopped (all {written} writes completed, closed: {conn.IsClosed})";
                }
                catch (IOException)
                {
                    string next;
                    try
                    {
                        await stream.WriteAsync(chunk);
                        next = "completed";
                    }
                    catch (IOException)
                    {
                        next = "IOException";
                    }

                    string flush;
                    try
                    {
                        await stream.FlushAsync();
                        flush = "quiet";
                    }
                    catch (Exception e)
                    {
                        flush = "threw " + e.GetType().Name;
                    }
                    result = $"IOException | next: {next} | flush: {flush} | read: {await stream.ReadAsync(buffer)}";
                }
            }
            catch (Exception e) when (real)
            {
                result = $"other: {e.GetType().Name}: {e.Message}";
            }
            finally
            {
                stream.Dispose();
                conn.DecRef();
                if (real)
                {
                    outcomes.Enqueue(result);
                    done.Signal();
                }
            }
        }, Config() with { Tcp = new TcpOptions { WriteSlabSize = Slab, PoolMax = 64, RecvQueueEntries = 64 } }).Port;

        var clientNotes = new ConcurrentQueue<string>();
        Parallel.For(0, clients, new ParallelOptions { MaxDegreeOfParallelism = 12 }, i =>
        {
            var random = new Random(i * 7919);
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 10_000 };
            client.Connect(IPAddress.Loopback, port);
            client.Send("go"u8);

            int want = random.Next(0, 256 * 1024);
            var buffer = new byte[16 * 1024];
            int got = 0;
            while (got < want)
            {
                int n = client.Receive(buffer, 0, Math.Min(buffer.Length, want - got), SocketFlags.None);
                if (n == 0)
                {
                    clientNotes.Enqueue($"client {i}: the server ended after {got} of {want} bytes");
                    break;
                }
                got += n;
            }

            switch (i % 3)
            {
                case 0:   // closed with the server's bytes unread: the kernel resets
                    client.Close();
                    break;
                case 1:   // a reset
                    client.LingerState = new LingerOption(true, 0);
                    client.Close();
                    break;
                default:  // a FIN first, reading on a moment, then gone
                    client.Shutdown(SocketShutdown.Send);
                    var until = Stopwatch.StartNew();
                    int ms = random.Next(0, 5);
                    while (until.ElapsedMilliseconds < ms && client.Poll(1_000, SelectMode.SelectRead))
                    {
                        if (client.Receive(buffer) == 0)
                        {
                            break;
                        }
                    }
                    client.Close();
                    break;
            }
        });

        bool finished = done.Wait(60_000);
        var tally = outcomes.GroupBy(o => o).OrderByDescending(g => g.Count()).Select(g => $"{g.Key} x{g.Count()}");
        string text = $"{(finished ? "" : $"ONLY {clients - done.CurrentCount} of {clients} handlers ended; ")}{string.Join(" ; ", tally)}"
                      + (clientNotes.IsEmpty ? "" : $" ; CLIENT NOTES: {string.Join(" / ", clientNotes.Take(5))} ({clientNotes.Count})");
        bool good = finished && clientNotes.IsEmpty
                    && outcomes.All(o => o == "IOException | next: IOException | flush: quiet | read: 0");
        return (text, good);
    }

    /// <summary>
    /// Duplex streams on connections moved between four reactors all along: each handler keeps a read waiting, as an
    /// HTTP/2 or WebSocket server does, so its connection moves between writes and while a flush is handed over, and
    /// writes until a write throws. Its client reads a random amount, slowly now and then, and leaves, half of them by a
    /// reset. Every write loop is to end with an IOException, and no client is to see the server end before it left.
    /// </summary>
    private static (string Tally, bool AllGood) StreamsLeavingWhileMoved(int clients)
    {
        const long Cap = 500_000;
        var outcomes = new ConcurrentQueue<string>();
        using var done = new CountdownEvent(clients);
        var clientNotes = new ConcurrentQueue<string>();
        long made;

        using (var fleet = new MoveFleet(4, async conn =>
        {
            var stream = new TcpConnectionStream(conn);
            bool real = false;
            string result = "?";
            try
            {
                var buffer = new byte[64];
                if (await stream.ReadAsync(buffer) == 0)
                {
                    return;   // the harness's listen probe
                }
                real = true;

                Task<long> reading = ReadToEnd(stream);
                var chunk = new byte[1024];
                long written = 0;
                try
                {
                    for (; written < Cap; written++)
                    {
                        await stream.WriteAsync(chunk);
                    }
                    result = $"never stopped (closed: {conn.IsClosed})";
                }
                catch (IOException)
                {
                    result = "IOException";
                }
                long tail = await reading;
                result += $" | the reader ended with {tail} more bytes";
            }
            catch (Exception e) when (real)
            {
                result = $"other: {e.GetType().Name}: {e.Message}";
            }
            finally
            {
                stream.Dispose();
                conn.DecRef();
                if (real)
                {
                    outcomes.Enqueue(result);
                    done.Signal();
                }
            }
        }))
        using (var shuffle = new Moves.Shuffle(fleet.Reactors))
        {
            Parallel.For(0, clients, new ParallelOptions { MaxDegreeOfParallelism = 12 }, i =>
            {
                var random = new Random(i * 104729);
                using Socket client = Moves.Connect(fleet.Port);
                client.Send("go"u8);

                int want = random.Next(64 * 1024, 768 * 1024);
                var buffer = new byte[8 * 1024];
                int got = 0;
                try
                {
                    while (got < want)
                    {
                        int n = client.Receive(buffer, 0, Math.Min(buffer.Length, want - got), SocketFlags.None);
                        if (n == 0)
                        {
                            clientNotes.Enqueue($"client {i}: the server ended after {got} of {want} bytes");
                            break;
                        }
                        got += n;
                        if (random.Next(8) == 0)
                        {
                            Thread.Sleep(1);   // slow now and then: the server's sends wait, and the connection moves meanwhile
                        }
                    }
                }
                catch (SocketException e)
                {
                    clientNotes.Enqueue($"client {i}: {e.SocketErrorCode} after {got} of {want} bytes");
                }

                if (i % 2 == 0)
                {
                    client.LingerState = new LingerOption(true, 0);
                }
                client.Close();
            });

            done.Wait(60_000);   // judged below, with what the handlers said
            made = shuffle.Made;
        }

        var tally = outcomes.GroupBy(o => o).OrderByDescending(g => g.Count()).Select(g => $"{g.Key} x{g.Count()}");
        string text = $"moves made: {made}; {(done.CurrentCount == 0 ? "" : $"ONLY {clients - done.CurrentCount} of {clients} handlers ended; ")}"
                      + string.Join(" ; ", tally)
                      + (clientNotes.IsEmpty ? "" : $" ; CLIENT NOTES: {string.Join(" / ", clientNotes.Take(5))} ({clientNotes.Count})");
        bool good = done.CurrentCount == 0 && clientNotes.IsEmpty && made > clients
                    && outcomes.All(o => o == "IOException | the reader ended with 0 more bytes");
        return (text, good);
    }

    private static async Task<long> ReadToEnd(Stream stream)
    {
        var buffer = new byte[256];
        long total = 0;
        int n;
        while ((n = await stream.ReadAsync(buffer)) > 0)
        {
            total += n;
        }
        return total;
    }

    /// <summary>
    /// An SslStream on the stream, as Playground/Tls/SslStream has it: the handler says "ready" once its handshake is
    /// done, reads the client's "go" and on to its close, loops on writes, then disposes the SslStream as an
    /// <c>await using</c> would. Says how the loop ended and how the dispose went.
    /// </summary>
    /// <remarks>
    /// The client closes only once it has read "ready", so the server's session tickets went out before its FIN, and the
    /// loop's first write is the first past the FIN.
    /// </remarks>
    private static string SslWriteToGonePeer(bool leaveInnerStreamOpen)
    {
        X509Certificate2 certificate = Certificate();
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
    /// A TLS 1.3 client that finishes its handshake, sends "go" or nothing, and closes at once, against a server whose
    /// reads after its first flight wait until the connection has closed, as on a reactor too busy to take up the
    /// client's Finished before its FIN: the server writes its session tickets after the FIN. Says how the server's
    /// handshake ended and what it read.
    /// </summary>
    private static string TlsCloseBeforeTickets(bool send)
    {
        X509Certificate2 certificate = Certificate();
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var gated = new ClosedFirstStream(new TcpConnectionStream(conn), conn);
            var ssl = new SslStream(gated, leaveInnerStreamOpen: false);
            bool real = false;
            try
            {
                try
                {
                    await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                    {
                        ServerCertificate = certificate,
                        EnabledSslProtocols = SslProtocols.Tls13,
                    });
                }
                catch (Exception) when (gated.BytesRead == 0)
                {
                    return;   // the harness's listen probe
                }
                catch (IOException e)
                {
                    outcome.TrySetResult($"handshake threw {e.GetType().Name}: {e.Message} (closed before the tickets: {gated.HeldUntilClosed})");
                    return;
                }
                real = true;

                var buffer = new byte[64];
                var got = new StringBuilder();
                int n;
                while ((n = await ssl.ReadAsync(buffer)) > 0)
                {
                    got.Append(Encoding.ASCII.GetString(buffer, 0, n));
                }
                outcome.TrySetResult($"handshake ok, read [{got}]");
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                ssl.Dispose();
                gated.Dispose();
                conn.DecRef();
            }
        }, Config()).Port;

        using (var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 10_000 })
        {
            socket.Connect(IPAddress.Loopback, port);
            using var client = new SslStream(new NetworkStream(socket, ownsSocket: false), leaveInnerStreamOpen: false);
            client.AuthenticateAsClient(new SslClientAuthenticationOptions
            {
                TargetHost = "localhost",
                EnabledSslProtocols = SslProtocols.Tls13,
                RemoteCertificateValidationCallback = (_, _, _, _) => true,
            });
            if (send)
            {
                client.Write("go"u8);
            }
        }   // and gone at once, the server's session tickets unread

        Assert.True(outcome.Task.Wait(10_000), "the handler never finished");
        return outcome.Task.Result;
    }

    /// <summary>
    /// Holds every read made after the server's first write (its ServerHello flight) until the connection has closed, so
    /// the client's Finished, its data and its FIN have all arrived, and the FIN has been seen, before the server takes up
    /// the Finished and writes its session tickets.
    /// </summary>
    private sealed class ClosedFirstStream(TcpConnectionStream inner, TcpConnection conn) : Stream
    {
        private bool _wrote;
        public long BytesRead;
        public bool HeldUntilClosed;

        public override bool CanRead => true;
        public override bool CanWrite => true;
        public override bool CanSeek => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (_wrote && !HeldUntilClosed)
            {
                var since = Stopwatch.StartNew();
                while (!conn.IsClosed && since.ElapsedMilliseconds < 5_000)
                {
                    await Task.Delay(1);
                }
                HeldUntilClosed = conn.IsClosed;
            }
            int n = await inner.ReadAsync(buffer, cancellationToken);
            BytesRead += n;
            return n;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            => ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            _wrote = true;
            return inner.WriteAsync(buffer, cancellationToken);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            => WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                inner.Dispose();
            }
            base.Dispose(disposing);
        }
    }

    private static X509Certificate2 Certificate()
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        X509Certificate2 certificate = X509Certificate2.CreateFromPemFile(certPath, keyPath);
        return X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pfx), null);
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

    private static ServerConfig Config(bool zeroCopy = false) => new()
    {
        RecvBufferSize = 4096, RecvSlots = 64,
        Tcp = new TcpOptions { WriteSlabSize = Slab, PoolMax = 8, RecvQueueEntries = 64, ZeroCopySend = zeroCopy },
    };
}
