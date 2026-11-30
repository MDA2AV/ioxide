using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// Ending a read that waits on a quiet peer, or a flush that waits on a peer that stopped reading, through the two ways
/// the BCL contracts give a caller: <see cref="PipeReader.CancelPendingRead"/> and <see cref="PipeWriter.CancelPendingFlush"/>,
/// and the <see cref="CancellationToken"/> that <see cref="PipeReader.ReadAsync"/>, <see cref="PipeWriter.FlushAsync"/> and
/// <see cref="Stream.ReadAsync(Memory{byte}, CancellationToken)"/> take (#673).
/// </summary>
/// <remarks>
/// A Pipe ends a parked read or flush at once on either; a NetworkStream ends its read on the token. Code built on them
/// uses both to stop a read loop - at shutdown, on an idle or handshake timeout, when a websocket closes - or to stop
/// waiting on a client that does not drain, and SslStream passes its own token (AuthenticateAsServerAsync's) on to the
/// stream it reads. A read that ignores them waits for the peer's next bytes, or its close, or
/// <see cref="TcpOptions.ReadTimeoutMs"/>; a flush, for the peer to read, or <see cref="TcpOptions.SendTimeoutMs"/>. With
/// those at 0, for good.
///
/// Ending a flush early cannot hand the slab back while the kernel reads it, and does not have to: writes stay refused
/// while the send is in flight, so only the wait ends, and the send goes on. A send the kernel completes within a turn of
/// the reactor reports the cancel itself, as it always did.
///
/// Every handler ignores its first connection when that connection sends nothing and closes: TestServer proves a port
/// is listening by connecting and dropping.
/// </remarks>
internal static class AdapterCancellationTests
{
    // Long enough that a read still parked is parked, not slow: an ended read returns at once.
    private const int ParkedMs = 3_000;

    public static void Register(Runner runner)
    {
        runner.Test("pipereader: CancelPendingRead ends a read parked on a quiet peer, as canceled", () =>
        {
            string outcome = OnParkedPipeRead(static (reader, parked) =>
            {
                reader.CancelPendingRead();
                return parked;
            });

            Assert.Equal("ended: canceled True, completed False, 0 bytes", outcome);
        });

        runner.Test("pipereader: control: CancelPendingRead before a read makes it return at once, canceled, with what is held, and the read after it waits for new bytes", () =>
        {
            var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async (_, conn) =>
            {
                var reader = new TcpConnectionPipeReader(conn);
                bool real = false;
                try
                {
                    ReadResult first = await reader.ReadAsync();
                    if (first.Buffer.IsEmpty && first.IsCompleted)
                    {
                        return;   // the harness's listen probe
                    }
                    real = true;
                    while (first.Buffer.Length < 2)
                    {
                        reader.AdvanceTo(first.Buffer.Start, first.Buffer.End);
                        first = await reader.ReadAsync();
                    }

                    reader.AdvanceTo(first.Buffer.Start, first.Buffer.End);   // held, all of it examined
                    reader.CancelPendingRead();

                    ValueTask<ReadResult> read = reader.ReadAsync();
                    bool atOnce = read.IsCompleted;
                    ReadResult canceled = await read;
                    string before = $"at once {atOnce}, canceled {canceled.IsCanceled}, '{Text(canceled.Buffer)}'";
                    reader.AdvanceTo(canceled.Buffer.Start, canceled.Buffer.End);

                    ready.TrySetResult();   // the client sends its next byte now
                    ReadResult next = await reader.ReadAsync();
                    outcome.TrySetResult($"{before} | then '{Text(next.Buffer)}', canceled {next.IsCanceled}");
                    reader.AdvanceTo(next.Buffer.End);
                }
                catch (Exception e) when (real)
                {
                    outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    reader.Complete();
                    conn.DecRef();
                }
            }, Config()).Port;

            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            client.Connect(IPAddress.Loopback, port);
            client.Send("go"u8);
            Assert.True(ready.Task.Wait(10_000), "the handler never reached its canceled read");
            client.Send("!"u8);

            Assert.True(outcome.Task.Wait(10_000), "the read after the canceled one never returned");
            Assert.Equal("at once True, canceled True, 'go' | then 'go!', canceled False", outcome.Task.Result);
        });

        runner.Test("pipereader: a read whose token is canceled while it waits ends with OperationCanceledException", () =>
        {
            using var cts = new CancellationTokenSource();
            string outcome = OnParkedPipeRead((reader, _) =>
            {
                ValueTask<ReadResult> parked = reader.ReadAsync(cts.Token);
                cts.Cancel();
                return parked;
            }, armOwnRead: true);

            Assert.Equal("ended: OperationCanceledException", outcome);
        });

        runner.Test("pipereader: a read whose token was canceled before it was made, with nothing to read, ends with OperationCanceledException", () =>
        {
            string outcome = OnParkedPipeRead(static (reader, _) => reader.ReadAsync(new CancellationToken(canceled: true)), armOwnRead: true);

            Assert.Equal("ended: OperationCanceledException", outcome);
        });

        runner.Test("stream: a read whose token is canceled while it waits ends with OperationCanceledException", () =>
        {
            var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async (_, conn) =>
            {
                var stream = new TcpConnectionStream(conn);
                bool real = false;
                try
                {
                    var buffer = new byte[16];
                    if (await stream.ReadAsync(buffer) == 0)
                    {
                        return;   // the harness's listen probe
                    }
                    real = true;

                    using var cts = new CancellationTokenSource();
                    ValueTask<int> parked = stream.ReadAsync(buffer, cts.Token);   // the client sends nothing more
                    if (parked.IsCompleted)
                    {
                        outcome.TrySetResult("the read did not wait");
                        return;
                    }
                    cts.Cancel();

                    outcome.TrySetResult(await EndOf(parked.AsTask(), static n => $"returned {n}"));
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
                Assert.True(outcome.Task.Wait(ParkedMs + 10_000), "the handler never reported");
            }   // the close ends a read left parked

            Assert.Equal("ended: OperationCanceledException", outcome.Task.Result);
        });

        runner.Test("stream: an SslStream handshake whose token is canceled while it waits on a client that sends no more ends with OperationCanceledException", () =>
        {
            // AuthenticateAsServerAsync(options, token) as a handshake timeout: SslStream hands the token to every read it
            // makes of the stream under it.
            (string certPath, string keyPath) = TestCert.Ensure();
            using var certificate = X509Certificate2.CreateFromPemFile(certPath, keyPath);
            var canceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var otherEnds = new ConcurrentQueue<string>();   // the listen probe's, which closes at once, and any wrong one

            int port = TestServer.StartConfigured(async (_, conn) =>
            {
                using var cts = new CancellationTokenSource(300);
                var ssl = new SslStream(new TcpConnectionStream(conn), leaveInnerStreamOpen: false);
                try
                {
                    await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions { ServerCertificate = certificate }, cts.Token);
                    otherEnds.Enqueue("a handshake completed");
                }
                catch (OperationCanceledException)
                {
                    canceled.TrySetResult();
                }
                catch (Exception e)
                {
                    otherEnds.Enqueue($"{e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    await ssl.DisposeAsync();
                    conn.DecRef();
                }
            }, Config()).Port;

            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            client.Connect(IPAddress.Loopback, port);
            client.Send(new byte[] { 0x16 });   // the first byte of a ClientHello's record, and no more
            Assert.True(canceled.Task.Wait(ParkedMs),
                $"the handshake was still waiting on the client long after its token was canceled; other handshakes ended: [{string.Join("; ", otherEnds)}]");
        });

        foreach (bool byToken in new[] { false, true })
        {
            string how = byToken ? "a read whose token is canceled" : "CancelPendingRead";
            runner.Test($"pipereader: {how} from another thread ends a read parked on a connection that moved to another reactor, and the reader resumes there", () =>
                ReadOfAMovedConnection(byToken));
        }

        runner.Test("pipereader: every CancelPendingRead from another thread ends a read, wherever the reader is when it lands", () =>
        {
            const int Rounds = 2_000;
            var reader = new TaskCompletionSource<TcpConnectionPipeReader>(TaskCreationOptions.RunContinuationsAsynchronously);
            var failed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var canceled = new SemaphoreSlim(0);

            int port = TestServer.StartConfigured(async (_, conn) =>
            {
                var own = new TcpConnectionPipeReader(conn);
                bool real = false;
                try
                {
                    ReadResult first = await own.ReadAsync();
                    if (first.Buffer.IsEmpty && first.IsCompleted)
                    {
                        return;   // the harness's listen probe
                    }
                    real = true;
                    own.AdvanceTo(first.Buffer.End);
                    reader.TrySetResult(own);

                    for (int i = 0; ; i++)
                    {
                        if ((i & 1) == 1)
                        {
                            await Task.Yield();   // every other read is made off the reactor, racing the wake there
                        }
                        ReadResult read = await own.ReadAsync();
                        own.AdvanceTo(read.Buffer.End);
                        if (read.IsCompleted)
                        {
                            return;
                        }
                        if (read.IsCanceled)
                        {
                            canceled.Release();
                        }
                    }
                }
                catch (Exception e) when (real)
                {
                    failed.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    own.Complete();
                    conn.DecRef();
                }
            }, Config()).Port;

            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            client.Connect(IPAddress.Loopback, port);
            client.Send("go"u8);
            Assert.True(reader.Task.Wait(10_000), "the handler never read the client's first bytes");

            var random = new Random(673);
            for (int round = 0; round < Rounds; round++)
            {
                Thread.SpinWait(random.Next(0, 4_000));   // lands anywhere: parked, on its way to the park, between reads
                reader.Task.Result.CancelPendingRead();
                Assert.True(canceled.Wait(5_000),
                    $"round {round}: the cancel never ended a read{(failed.Task.IsCompleted ? ": " + failed.Task.Result : "")}");
            }
        });

        runner.Test("pipereader: reads whose tokens are canceled on other threads, around the moment they park, all end with OperationCanceledException", () =>
        {
            const int Rounds = 300;
            var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async (_, conn) =>
            {
                var reader = new TcpConnectionPipeReader(conn);
                bool real = false;
                try
                {
                    ReadResult first = await reader.ReadAsync();
                    if (first.Buffer.IsEmpty && first.IsCompleted)
                    {
                        return;   // the harness's listen probe
                    }
                    real = true;
                    reader.AdvanceTo(first.Buffer.End);

                    var random = new Random(673);
                    for (int round = 0; round < Rounds; round++)
                    {
                        // Canceled by a pool thread after a random spin, so it lands anywhere: before the read, on its way to
                        // the park, parked. CancelAfter would land at two points only, as it counts whole milliseconds.
                        var cts = new CancellationTokenSource();
                        ThreadPool.UnsafeQueueUserWorkItem(static state =>
                        {
                            Thread.SpinWait(state.Spins);
                            state.Cts.Cancel();
                        }, (Cts: cts, Spins: random.Next(0, 4_000)), preferLocal: false);
                        if ((round & 1) == 1)
                        {
                            await Task.Yield();
                        }

                        Task<ReadResult> read = reader.ReadAsync(cts.Token).AsTask();
                        if (await Task.WhenAny(read, Task.Delay(5_000)) != read)
                        {
                            outcome.TrySetResult($"round {round}: still parked 5 s after its token was canceled");
                            return;
                        }
                        try
                        {
                            ReadResult result = await read;
                            outcome.TrySetResult($"round {round}: returned canceled {result.IsCanceled}, completed {result.IsCompleted}, {result.Buffer.Length} bytes");
                            return;
                        }
                        catch (OperationCanceledException)
                        {
                        }
                    }
                    outcome.TrySetResult("all ended with OperationCanceledException");
                }
                catch (Exception e) when (real)
                {
                    outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    reader.Complete();
                    conn.DecRef();
                }
            }, Config()).Port;

            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            client.Connect(IPAddress.Loopback, port);
            client.Send("go"u8);
            Assert.True(outcome.Task.Wait(60_000), "the handler never reported");
            Assert.Equal("all ended with OperationCanceledException", outcome.Task.Result);
        });

        runner.Test("pipewriter: CancelPendingFlush ends a flush parked on a peer that stopped reading, as canceled", () =>
        {
            string outcome = OnParkedFlush(static (writer, _) => writer.CancelPendingFlush());

            Assert.Equal("ended: canceled True", outcome);
        });

        runner.Test("pipewriter: a flush whose token is canceled while it waits on a peer that stopped reading ends with OperationCanceledException", () =>
        {
            string outcome = OnParkedFlush(static (_, cts) => cts.Cancel(), withToken: true);

            Assert.Equal("ended: OperationCanceledException", outcome);
        });

        runner.Test("pipewriter: a flush whose caller was let go is still sent whole, once: writes are refused until it is done, a FlushAsync waits for it (and a cancel ends that wait too), and the writer is used again after", () =>
            LetGoFlushKeepsItsSend());

        // Under zero-copy a send the kernel took whole still holds the slab until its notification, after the peer's ACK: the
        // cancel waits for it a little, so the flush reports it and the write after it is taken, as with a plain send.
        foreach (int size in new[] { 5, 64 * 1024 })
        {
            runner.Test($"pipewriter: control: under ZeroCopySend, CancelPendingFlush right after each of 200 flushes of {size} bytes on the reactor is reported by that flush, and the write after it is taken", () =>
                ZeroCopyCancelThenWrite(size), skip: !TestServer.KernelAtLeast(6, 0));
        }

        runner.Test("pipewriter: control: CancelPendingFlush while a flush the kernel completes at once is in flight is reported by that flush, and a write right after it is not refused", () =>
        {
            var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async (_, conn) =>
            {
                var writer = new TcpConnectionPipeWriter(conn);
                bool real = false;
                try
                {
                    if (!await Asked(conn))
                    {
                        return;   // the harness's listen probe
                    }
                    real = true;

                    // On the reactor: the flush is staged for its next wait, and the cancel is looked at before that wait.
                    writer.Write("hello"u8);
                    ValueTask<FlushResult> flush = writer.FlushAsync();
                    writer.CancelPendingFlush();
                    FlushResult first = await flush;

                    writer.Write(" world"u8);   // refused, were the caller let go before its send completed
                    FlushResult second = await writer.FlushAsync();
                    outcome.TrySetResult($"canceled {first.IsCanceled} | then canceled {second.IsCanceled}");
                }
                catch (Exception e) when (real)
                {
                    outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    writer.Complete();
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

            Assert.True(outcome.Task.Wait(10_000), "the handler never reported");
            Assert.Equal("canceled True | then canceled False", outcome.Task.Result);
            Assert.Equal("hello world", Encoding.ASCII.GetString(received.ToArray()));
        });

        runner.Test("pipewriter: control: CancelPendingFlush before a flush makes it return at once, canceled, and every byte still goes out once, in order", () =>
        {
            var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async (_, conn) =>
            {
                var writer = new TcpConnectionPipeWriter(conn);
                bool real = false;
                try
                {
                    if (!await Asked(conn))
                    {
                        return;   // the harness's listen probe
                    }
                    real = true;

                    writer.Write("hello"u8);
                    writer.CancelPendingFlush();
                    ValueTask<FlushResult> canceled = writer.FlushAsync();
                    bool atOnce = canceled.IsCompleted;
                    FlushResult first = await canceled;

                    writer.Write(" world"u8);
                    FlushResult second = await writer.FlushAsync();
                    outcome.TrySetResult($"at once {atOnce}, canceled {first.IsCanceled} | then canceled {second.IsCanceled}");
                }
                catch (Exception e) when (real)
                {
                    outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    writer.Complete();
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

            Assert.True(outcome.Task.Wait(10_000), "the handler never reported");
            Assert.Equal("at once True, canceled True | then canceled False", outcome.Task.Result);
            Assert.Equal("hello world", Encoding.ASCII.GetString(received.ToArray()));
        });
    }

    /// <summary>
    /// A handler that reads the client's "go", consumes it, parks a read on the now quiet peer (or has
    /// <paramref name="cancel"/> arm its own, with <paramref name="armOwnRead"/>), lets <paramref name="cancel"/> act on
    /// it, and says how the read ended: within <see cref="ParkedMs"/>, or not.
    /// </summary>
    private static string OnParkedPipeRead(Func<TcpConnectionPipeReader, ValueTask<ReadResult>, ValueTask<ReadResult>> cancel,
        bool armOwnRead = false)
    {
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var reader = new TcpConnectionPipeReader(conn);
            bool real = false;
            try
            {
                ReadResult first = await reader.ReadAsync();
                if (first.Buffer.IsEmpty && first.IsCompleted)
                {
                    return;   // the harness's listen probe
                }
                real = true;
                reader.AdvanceTo(first.Buffer.End);

                ValueTask<ReadResult> parked = armOwnRead ? default : reader.ReadAsync();   // the client sends nothing more
                if (!armOwnRead && parked.IsCompleted)
                {
                    outcome.TrySetResult("the read did not park");
                    return;
                }

                ValueTask<ReadResult> read = cancel(reader, parked);
                outcome.TrySetResult(await EndOf(read.AsTask(),
                    static r => $"canceled {r.IsCanceled}, completed {r.IsCompleted}, {r.Buffer.Length} bytes"));
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                reader.Complete();
                conn.DecRef();
            }
        }, Config()).Port;

        using (var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
        {
            client.Connect(IPAddress.Loopback, port);
            client.Send("go"u8);
            Assert.True(outcome.Task.Wait(ParkedMs + 10_000), "the handler never reported");
        }   // the close ends a read left parked

        return outcome.Task.Result;
    }

    /// <summary>
    /// A read parked on a quiet peer, its connection moved to the fleet's second reactor while it waits, ended from the
    /// test's thread: it has to be woken where the connection is now, and its handler goes on there.
    /// </summary>
    private static void ReadOfAMovedConnection(bool byToken)
    {
        // One of each per connection: Connect drops the clients the kernel gave the other reactor, and their handlers run too.
        var readers = new ConcurrentDictionary<TcpConnection, (TcpConnectionPipeReader Reader, CancellationTokenSource Cts)>();
        var outcomes = new ConcurrentDictionary<TcpConnection, TaskCompletionSource<string>>();
        TaskCompletionSource<string> OutcomeOf(TcpConnection conn)
            => outcomes.GetOrAdd(conn, static _ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously));

        using var fleet = new MoveFleet(2, async conn =>
        {
            var reader = new TcpConnectionPipeReader(conn);
            using var cts = new CancellationTokenSource();
            readers[conn] = (reader, cts);
            try
            {
                ReadResult read = await reader.ReadAsync(byToken ? cts.Token : default);
                OutcomeOf(conn).TrySetResult($"canceled {read.IsCanceled}, {read.Buffer.Length} bytes, on reactor {Reactor.Current?.ShardIndex}");
                reader.AdvanceTo(read.Buffer.End);
            }
            catch (OperationCanceledException)
            {
                OutcomeOf(conn).TrySetResult($"OperationCanceledException, on reactor {Reactor.Current?.ShardIndex}");
            }
            catch (Exception e)
            {
                OutcomeOf(conn).TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                reader.Complete();
                conn.DecRef();
            }
        });

        (Socket _, TcpConnection conn) = fleet.Connect();
        Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(conn), 5_000), "the handler never got to wait");
        Moves.To(conn, fleet.B);

        (TcpConnectionPipeReader reader, CancellationTokenSource cts) = readers[conn];
        if (byToken)
        {
            cts.Cancel();
        }
        else
        {
            reader.CancelPendingRead();
        }

        Task<string> outcome = OutcomeOf(conn).Task;
        Assert.True(outcome.Wait(ParkedMs), $"the read was still parked {ParkedMs} ms after it was asked to end: {Moves.Describe(conn)}");
        Assert.Equal(byToken
            ? $"OperationCanceledException, on reactor {fleet.B.ShardIndex}"
            : $"canceled True, 0 bytes, on reactor {fleet.B.ShardIndex}", outcome.Result);
    }

    /// <summary>Far past what the server's socket and a peer reading nothing through a 4 KB window can hold.</summary>
    private const int UnreadBytes = 32 * 1024 * 1024;

    /// <summary>
    /// A handler that answers the client's "go" with <see cref="UnreadBytes"/> through a pipe writer, to a client that
    /// reads none of it, so the flush waits on the kernel's send; lets <paramref name="cancel"/> act on it once it has
    /// waited a while, and says how the flush ended: within <see cref="ParkedMs"/>, or not.
    /// </summary>
    private static string OnParkedFlush(Action<TcpConnectionPipeWriter, CancellationTokenSource> cancel, bool withToken = false)
    {
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var writer = new TcpConnectionPipeWriter(conn);
            using var cts = new CancellationTokenSource();
            bool real = false;
            try
            {
                if (!await Asked(conn))
                {
                    return;   // the harness's listen probe
                }
                real = true;

                writer.Write(new byte[UnreadBytes]);
                Task<FlushResult> flush = writer.FlushAsync(withToken ? cts.Token : default).AsTask();
                await Task.Delay(500);   // the send is with the kernel by now, waiting on the window
                if (flush.IsCompleted)
                {
                    throw new SkipException("the socket took the whole response, so no flush waited");
                }

                cancel(writer, cts);
                outcome.TrySetResult(await EndOf(flush, static r => $"canceled {r.IsCanceled}"));
            }
            catch (SkipException e)
            {
                outcome.TrySetResult("skip: " + e.Message);
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                writer.Complete();
                conn.DecRef();
            }
        }, Config()).Port;

        using (var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            ReceiveBufferSize = 4096,   // before the connect, so the window the server sees is small
        })
        {
            client.Connect(IPAddress.Loopback, port);
            client.Send("go"u8);
            Assert.True(outcome.Task.Wait(ParkedMs + 10_000), "the handler never reported");
        }   // closed with the response unread: the send fails, which ends a flush left waiting

        string result = outcome.Task.Result;
        if (result.StartsWith("skip: ", StringComparison.Ordinal))
        {
            throw new SkipException(result["skip: ".Length..]);
        }
        return result;
    }

    /// <summary>
    /// The flush of <see cref="OnParkedFlush"/>, its caller let go by a cancel: what it handed the kernel goes on. Until
    /// it is done a write is refused, as while any flush is in flight, and a FlushAsync waits for it: one whose token is
    /// canceled is let go again, and the next returns once the client has read everything. Then the writer flushes a tail,
    /// and the client gets each byte once, in order.
    /// </summary>
    private static void LetGoFlushKeepsItsSend()
    {
        var letGo = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var writer = new TcpConnectionPipeWriter(conn);
            bool real = false;
            try
            {
                if (!await Asked(conn))
                {
                    return;   // the harness's listen probe
                }
                real = true;

                var body = new byte[UnreadBytes];
                for (int i = 0; i < body.Length; i++)
                {
                    body[i] = At(i);
                }
                writer.Write(body);
                Task<FlushResult> flush = writer.FlushAsync().AsTask();
                await Task.Delay(500);
                if (flush.IsCompleted)
                {
                    letGo.TrySetResult("skip: the socket took the whole response, so no flush waited");
                    return;
                }

                writer.CancelPendingFlush();
                string ended = await EndOf(flush, static r => $"canceled {r.IsCanceled}");
                string write;
                try
                {
                    writer.GetSpan(1);
                    write = "a write was taken";
                }
                catch (InvalidOperationException)
                {
                    write = "a write is refused";
                }
                // Waits for that send, as a Pipe's flush waits for its reader; a cancel ends this wait as any flush's.
                using var cts = new CancellationTokenSource();
                Task<FlushResult> rejoined = writer.FlushAsync(cts.Token).AsTask();
                await Task.Delay(300);
                string waited = rejoined.IsCompleted ? "a FlushAsync did not wait" : "a FlushAsync waits";
                cts.Cancel();
                string canceledWait = await EndOf(rejoined, static r => $"canceled {r.IsCanceled}");

                Task<FlushResult> again = writer.FlushAsync().AsTask();
                letGo.TrySetResult($"{ended}; {write}; {waited}, {canceledWait}");   // the client reads now
                string sent = await EndOf(again, static r => $"canceled {r.IsCanceled}");
                if (sent != "ended: canceled False")
                {
                    outcome.TrySetResult($"the FlushAsync made after the cancel {sent}");
                    return;
                }
                writer.Write("tail"u8);
                FlushResult tail = await writer.FlushAsync();
                outcome.TrySetResult($"the tail's flush: canceled {tail.IsCanceled}");
            }
            catch (Exception e) when (real)
            {
                letGo.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                writer.Complete();
                conn.DecRef();
            }
        }, Config()).Port;

        // The kernel's own buffers, which a client that reads nothing fills long before the response is out.
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 30_000 };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);
        Assert.True(letGo.Task.Wait(ParkedMs + 10_000), "the handler never reported");
        if (letGo.Task.Result.StartsWith("skip: ", StringComparison.Ordinal))
        {
            throw new SkipException(letGo.Task.Result["skip: ".Length..]);
        }
        Assert.Equal("ended: canceled True; a write is refused; a FlushAsync waits, ended: OperationCanceledException", letGo.Task.Result);

        var buffer = new byte[64 * 1024];
        long got = 0;
        var tail = new MemoryStream();
        while (true)
        {
            int n = client.Receive(buffer);
            if (n == 0)
            {
                break;
            }
            for (int i = 0; i < n; i++, got++)
            {
                if (got < UnreadBytes)
                {
                    Assert.True(buffer[i] == At(got), $"byte {got} of the response came wrong");
                }
                else
                {
                    tail.WriteByte(buffer[i]);
                }
            }
        }

        Assert.True(outcome.Task.Wait(10_000), "the handler never flushed its tail");
        Assert.Equal("the tail's flush: canceled False", outcome.Task.Result);
        Assert.Equal((long)UnreadBytes + 4, got);
        Assert.Equal("tail", Encoding.ASCII.GetString(tail.ToArray()));
    }

    /// <summary>
    /// On the reactor, 200 times on one connection: <paramref name="size"/> bytes written, flushed with
    /// <see cref="TcpOptions.ZeroCopySend"/>, the flush canceled at once, and the next round's bytes written. A client that
    /// reads all the time ACKs each send promptly, so its notification follows within the cancel's wait: every flush
    /// reports the cancel itself, and no write is refused. Every byte arrives once, in order.
    /// </summary>
    private static void ZeroCopyCancelThenWrite(int size)
    {
        const int Rounds = 200;
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var writer = new TcpConnectionPipeWriter(conn);
            bool real = false;
            int canceled = 0, refused = 0;
            long position = 0;
            try
            {
                if (!await Asked(conn))
                {
                    return;   // the harness's listen probe
                }
                real = true;

                for (int round = 0; round < Rounds; round++)
                {
                    Span<byte> span;
                    try
                    {
                        span = writer.GetSpan(size);
                    }
                    catch (InvalidOperationException)
                    {
                        refused++;   // its caller was let go with the send outstanding: waited for, then the round goes on
                        await writer.FlushAsync();
                        span = writer.GetSpan(size);
                    }
                    for (int i = 0; i < size; i++)
                    {
                        span[i] = At(position + i);
                    }
                    writer.Advance(size);
                    position += size;

                    ValueTask<FlushResult> flush = writer.FlushAsync();
                    writer.CancelPendingFlush();
                    if ((await flush).IsCanceled)
                    {
                        canceled++;
                    }
                }
                outcome.TrySetResult($"{canceled} of {Rounds} reported canceled, {refused} writes refused");
            }
            catch (Exception e) when (real)
            {
                outcome.TrySetResult($"threw {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                writer.Complete();
                conn.DecRef();
            }
        }, new ServerConfig
        {
            RecvBufferSize = 4096, RecvSlots = 64,
            Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64, ZeroCopySend = true },
        }).Port;

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 30_000 };
        client.Connect(IPAddress.Loopback, port);
        client.Send("go"u8);

        var buffer = new byte[256 * 1024];
        long got = 0;
        int n;
        while ((n = client.Receive(buffer)) > 0)
        {
            for (int i = 0; i < n; i++, got++)
            {
                Assert.True(buffer[i] == At(got), $"byte {got} came wrong");
            }
        }

        Assert.True(outcome.Task.Wait(10_000), "the handler never reported");
        Assert.Equal($"{Rounds} of {Rounds} reported canceled, 0 writes refused", outcome.Task.Result);
        Assert.Equal((long)Rounds * size, got);
    }

    private static byte At(long position) => (byte)((position * 31) ^ (position >> 13));

    // Whether the first read brought bytes - the readiness probe's brings none.
    private static async Task<bool> Asked(TcpConnection conn)
    {
        RecvSnapshot snapshot = await conn.ReadAsync();
        bool asked = false;
        while (conn.TryGetItem(snapshot, out ioxide.utils.SpscRecvRing.Item item))
        {
            if (item.HasBuffer)
            {
                asked = true;
                conn.ReturnBuffer(in item);
            }
        }
        return asked;
    }

    // How a read or a flush that was asked to end ended, within ParkedMs. One still parked is left to the client's close,
    // which ends it.
    private static async Task<string> EndOf<T>(Task<T> read, Func<T, string> describe)
    {
        if (await Task.WhenAny(read, Task.Delay(ParkedMs)) != read)
        {
            _ = read.ContinueWith(static t => _ = t.Exception, TaskScheduler.Default);   // observed, whatever it ends with
            return $"still parked {ParkedMs} ms after it was asked to end";
        }

        try
        {
            return $"ended: {describe(await read)}";
        }
        catch (OperationCanceledException)
        {
            return "ended: OperationCanceledException";
        }
        catch (Exception e)
        {
            return $"ended: {e.GetType().Name}: {e.Message}";
        }
    }

    private static string Text(in ReadOnlySequence<byte> buffer) => Encoding.ASCII.GetString(buffer.ToArray());

    private static ServerConfig Config() => new()
    {
        RecvBufferSize = 4096, RecvSlots = 64,
        Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
    };
}
