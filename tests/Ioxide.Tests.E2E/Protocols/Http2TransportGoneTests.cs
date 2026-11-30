using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using ioxide;
using ioxide.http2;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// ioxide.http2 over a transport that says its peer has gone by throwing an IOException, as a Stream does (an SslStream
/// on a TcpConnectionStream, a NetworkStream), where ioxide's own pipes report a completed flush. A handler hears the
/// same either way, <see cref="FlushResult.IsCompleted"/> as <see cref="Http2ResponseWriter.FlushAsync"/> promises, and
/// no handler fault is reported for a peer that left.
/// </summary>
/// <remarks>
/// Every handler ignores its first connection when that connection sends nothing and closes: TestServer proves a port
/// is listening by connecting and dropping.
/// </remarks>
internal static class Http2TransportGoneTests
{
    public static void Register(Runner runner)
    {
        runner.Test("h2 (ioxide.http2): a streamed handler's FlushAsync that the transport refuses with an IOException reports IsCompleted, and no handler fault is reported", () =>
        {
            Assert.Equal("flush 4 reported IsCompleted | faults: none", OverGoneTransport(returnAt: 0));
        });

        runner.Test("h2 (ioxide.http2): a handler that returned, its END_STREAM flush refused by the transport with an IOException, is reported no fault", () =>
        {
            Assert.Equal("returned | faults: none", OverGoneTransport(returnAt: 4));
        });

        runner.Test("h2 (ioxide.http2) over an SslStream on a TcpConnectionStream: a streamed handler's FlushAsync waiting when the client resets reports IsCompleted, and no handler fault is reported", () =>
        {
            string result = OverSslReset();
            Assert.True(result.StartsWith("flush ", StringComparison.Ordinal) && result.EndsWith(" reported IsCompleted | faults: none", StringComparison.Ordinal),
                $"the handler was not told the peer had gone as IsCompleted: {result}");
        });
    }

    /// <summary>
    /// A streamed handler over ioxide's TCP pipe whose flush throws an IOException from its fourth flush on, as a Stream's
    /// write does once its peer has gone. Out of the pass that dispatched it first, so each flush is the handler's own.
    /// With <paramref name="returnAt"/> 0 the handler flushes until told the peer has gone; otherwise it stages that many
    /// KiB, flushing all but the last, and returns, so the stack's END_STREAM flush is the one refused. Says what the
    /// handler saw and what OnHandlerFault was told.
    /// </summary>
    private static string OverGoneTransport(int returnAt)
    {
        const int GoneAt = 4;
        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var faults = new ConcurrentQueue<string>();
        int refused = 0;

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            var pipe = new GonePipe(new TcpConnectionDualPipe(conn), () => Interlocked.Increment(ref refused));
            bool served = false;
            try
            {
                var h2 = new Http2Connection(pipe, new Http2Options
                {
                    OnHandlerFault = (_, e) => faults.Enqueue($"{e.GetType().Name}: {e.Message}"),
                });
                await h2.RunAsync(async (Http2Request request, Http2ResponseWriter writer) =>
                {
                    served = true;
                    writer.WriteHeaders(new Http2Response { Status = 200 });
                    await new RingTimer(Reactor.Current!).DelayAsync(1);   // out of the dispatch pass: each flush below is a real one

                    for (int flush = 1; flush <= 2 * GoneAt; flush++)
                    {
                        writer.GetSpan(1024)[..1024].Fill((byte)'a');
                        writer.Advance(1024);
                        if (flush == GoneAt)
                        {
                            pipe.Gone = true;   // the peer goes: the transport refuses this flush, or the stack's END_STREAM one
                        }
                        if (flush == returnAt)
                        {
                            outcome.TrySetResult("returned");
                            return;
                        }

                        FlushResult result;
                        try
                        {
                            result = await writer.FlushAsync();
                        }
                        catch (Exception e)
                        {
                            outcome.TrySetResult($"flush {flush} threw {e.GetType().Name}");
                            throw;
                        }
                        if (result.IsCompleted)
                        {
                            outcome.TrySetResult($"flush {flush} reported IsCompleted");
                            return;
                        }
                    }
                    outcome.TrySetResult("never told the peer had gone");
                });
            }
            catch (Exception e) when (served)
            {
                faults.Enqueue($"connection: {e.GetType().Name}: {e.Message}");
            }
            finally
            {
                conn.DecRef();
                if (served)
                {
                    ended.TrySetResult();
                }
            }
        }, new ServerConfig()).Port;

        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        client.Connect(IPAddress.Loopback, port);
        client.Send(Request(scheme: 0x86));   // :scheme http

        Assert.True(outcome.Task.Wait(10_000), "the handler never reported");
        Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref refused) > 0, 10_000), "no flush reached the transport once the peer had gone");

        // A transport that refuses writes because its peer has gone ends its reads too, and that is what ends the stack's
        // read loop: the client leaves, only once the refused flush has decided what the handler and the fault hook hear.
        client.Close();
        Assert.True(ended.Task.Wait(10_000), "the connection never ended");
        return $"{outcome.Task.Result} | faults: {Faults(faults)}";
    }

    /// <summary>
    /// Playground/Http2/SslStream's stack, streamed: the handler writes 8 KiB at a time and awaits
    /// <see cref="Http2ResponseWriter.FlushAsync"/> until it reports the peer gone. The client opens every window, reads
    /// nothing through a 4 KB socket buffer, and resets once a flush has waited 300 ms. Says how the handler's loop ended
    /// and what OnHandlerFault was told.
    /// </summary>
    private static string OverSslReset()
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        X509Certificate2 certificate = X509Certificate2.CreateFromPemFile(certPath, keyPath);
        certificate = X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pfx), null);

        var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var faults = new ConcurrentQueue<string>();
        var progress = new long[2];   // flushes begun, flushes done

        int port = TestServer.StartConfigured(async (_, conn) =>
        {
            SslStream? ssl = null;
            bool real = false;
            try
            {
                ssl = new SslStream(new TcpConnectionStream(conn), leaveInnerStreamOpen: false);
                await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                {
                    ServerCertificate = certificate,
                    ApplicationProtocols = [SslApplicationProtocol.Http2],
                });
                real = true;   // the harness's listen probe never gets this far

                var h2 = new Http2Connection(new StreamDuplexPipe(ssl), new Http2Options
                {
                    OnHandlerFault = (_, e) => faults.Enqueue($"{e.GetType().Name}: {e.Message}"),
                });
                await h2.RunAsync(async (Http2Request request, Http2ResponseWriter writer) =>
                {
                    writer.WriteHeaders(new Http2Response { Status = 200 });
                    long flush = 0;
                    try
                    {
                        while (true)
                        {
                            writer.GetSpan(8192)[..8192].Fill((byte)'a');
                            writer.Advance(8192);
                            Volatile.Write(ref progress[0], ++flush);
                            FlushResult result = await writer.FlushAsync();
                            Volatile.Write(ref progress[1], flush);
                            if (result.IsCompleted)
                            {
                                outcome.TrySetResult($"flush {flush} reported IsCompleted");
                                return;
                            }
                        }
                    }
                    catch (Exception e)
                    {
                        outcome.TrySetResult($"flush {flush} threw {e.GetType().Name}: {e.Message}");
                        throw;
                    }
                });
            }
            catch (Exception e) when (real)
            {
                faults.Enqueue($"connection: {e.GetType().Name}: {e.Message}");
            }
            catch
            {
                // the listen probe's handshake
            }
            finally
            {
                ssl?.Dispose();
                conn.DecRef();
                if (real)
                {
                    ended.TrySetResult();
                }
            }
        }, new ServerConfig()).Port;

        using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveBufferSize = 4096 };
        socket.Connect(IPAddress.Loopback, port);
        using var tls = new SslStream(new NetworkStream(socket, ownsSocket: false), leaveInnerStreamOpen: false);
        tls.AuthenticateAsClient(new SslClientAuthenticationOptions
        {
            TargetHost = "localhost",
            ApplicationProtocols = [SslApplicationProtocol.Http2],
            RemoteCertificateValidationCallback = (_, _, _, _) => true,
        });
        Assert.Equal(SslApplicationProtocol.Http2, tls.NegotiatedApplicationProtocol);
        tls.Write(Request(scheme: 0x87));   // :scheme https
        tls.Flush();

        WaitForAStuckFlush(progress, outcome.Task);
        socket.LingerState = new LingerOption(true, 0);
        socket.Close();   // a reset

        Assert.True(outcome.Task.Wait(10_000), "the handler never reported");
        Assert.True(ended.Task.Wait(10_000), "the connection never ended");
        return $"{outcome.Task.Result} | faults: {Faults(faults)}";
    }

    // The flush in flight, by its number, once it has waited 300 ms; read begun first, as AdapterEndTests does.
    private static void WaitForAStuckFlush(long[] progress, Task done)
    {
        long waiting = 0;
        var since = Stopwatch.StartNew();
        var total = Stopwatch.StartNew();
        while (!done.IsCompleted && total.ElapsedMilliseconds < 15_000)
        {
            long begun = Volatile.Read(ref progress[0]);
            long inFlight = begun > Volatile.Read(ref progress[1]) ? begun : 0;
            if (inFlight != waiting)
            {
                waiting = inFlight;
                since.Restart();
            }
            else if (waiting != 0 && since.ElapsedMilliseconds >= 300)
            {
                return;
            }
            Thread.Sleep(10);
        }
        throw new SkipException("no flush waited on its send");
    }

    // What OnHandlerFault was told, once the stack has had time to tell it: a streamed handler's tail ends on its own.
    private static string Faults(ConcurrentQueue<string> faults)
    {
        var grace = Stopwatch.StartNew();
        while (faults.IsEmpty && grace.ElapsedMilliseconds < 500)
        {
            Thread.Sleep(10);
        }
        return faults.IsEmpty ? "none" : string.Join(" ; ", faults);
    }

    // The preface, every window opened to 2^31-1, and GET / on stream 1.
    private static byte[] Request(byte scheme)
    {
        var request = new List<byte>();
        request.AddRange("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray());
        request.AddRange(Frame(0x4, 0, 0, [0x00, 0x04, 0x7F, 0xFF, 0xFF, 0xFF]));   // SETTINGS: INITIAL_WINDOW_SIZE 2^31-1
        request.AddRange(Frame(0x8, 0, 0, [0x7F, 0xFF, 0x00, 0x00]));               // WINDOW_UPDATE: the connection's to 2^31-1
        byte[] block = [0x82, scheme, 0x84, 0x41, 0x09, .. "localhost"u8];           // GET, the scheme, /, localhost
        request.AddRange(Frame(0x1, 0x05, 1, block));                               // HEADERS 1: END_STREAM | END_HEADERS
        return request.ToArray();
    }

    private static byte[] Frame(byte type, byte flags, int stream, byte[] payload)
    {
        var frame = new byte[9 + payload.Length];
        frame[0] = (byte)(payload.Length >> 16);
        frame[1] = (byte)(payload.Length >> 8);
        frame[2] = (byte)payload.Length;
        frame[3] = type;
        frame[4] = flags;
        frame[5] = (byte)((stream >> 24) & 0x7F);
        frame[6] = (byte)(stream >> 16);
        frame[7] = (byte)(stream >> 8);
        frame[8] = (byte)stream;
        payload.CopyTo(frame, 9);
        return frame;
    }

    /// <summary>
    /// ioxide's TCP pipe, whose writer's flush throws an IOException once <see cref="Gone"/> is set, telling
    /// <paramref name="refused"/> each time.
    /// </summary>
    private sealed class GonePipe(IDuplexPipe inner, Action refused) : IDuplexPipe
    {
        private readonly GoneWriter _output = new(inner.Output, refused);

        public bool Gone
        {
            set => _output.Gone = value;
        }

        public PipeReader Input => inner.Input;
        public PipeWriter Output => _output;
    }

    private sealed class GoneWriter(PipeWriter inner, Action refused) : PipeWriter
    {
        public volatile bool Gone;

        public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
        {
            if (!Gone)
            {
                return inner.FlushAsync(cancellationToken);
            }
            refused();
            return ValueTask.FromException<FlushResult>(new IOException("Unable to write data to the transport connection: the peer has gone."));
        }

        public override void Advance(int bytes) => inner.Advance(bytes);
        public override Memory<byte> GetMemory(int sizeHint = 0) => inner.GetMemory(sizeHint);
        public override Span<byte> GetSpan(int sizeHint = 0) => inner.GetSpan(sizeHint);
        public override void CancelPendingFlush() => inner.CancelPendingFlush();
        public override void Complete(Exception? exception = null) => inner.Complete(exception);
    }

    private sealed class StreamDuplexPipe(Stream stream) : IDuplexPipe   // Playground/Http2/SslStream's
    {
        public PipeReader Input { get; } = PipeReader.Create(stream, new StreamPipeReaderOptions(leaveOpen: true));
        public PipeWriter Output { get; } = PipeWriter.Create(stream, new StreamPipeWriterOptions(leaveOpen: true));
    }
}
