using System.Buffers;
using System.IO.Pipelines;
using System.Collections.Concurrent;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// The TLS pipes' cancels abort the connection for the life the pipe was made for (#673): a pipe kept past that life
/// aborts nothing. <see cref="TcpConnection.Abort()"/> is a TCP-level end: over TLS the client gets what was flushed
/// before it, then a bare FIN, no close_notify, under BoringSSL and kTLS alike. Nothing written after it is encrypted:
/// a record encrypted and then dropped would put the session's sequence out of step with what the client gets. A
/// connection that isn't aborted still ends with its close_notify.
/// </summary>
internal static class TlsAbortTests
{
    private static readonly ServerConfig Config = new()
    {
        RecvBufferSize = 4096,
        RecvSlots = 256,
        Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64 },
    };

    private const int Body = 8 * 1024 * 1024;

    public static void Register(Runner runner, bool ktls)
    {
        foreach (bool kernelTx in new[] { false, true })
        {
            string how = kernelTx ? "kTLS TX" : "BoringSSL";
            runner.Test($"tls abort ({how}): Abort() mid-flush, a write flushed after it, the pipe disposed once the send is over, before the FIN: the client gets every byte flushed before, then a bare FIN, no close_notify, no decryption error",
                () => AbortMidFlush(kernelTx), skip: kernelTx && !ktls);
            runner.Test($"tls close ({how}): a pipe disposed once its flush has gone out, not aborted, still ends with close_notify",
                () => CleanClose(kernelTx), skip: kernelTx && !ktls);
        }

        runner.Test("tls close (BoringSSL): a connection closed without an abort, a write flushed after it, then the pipe disposed: nothing is encrypted after the close, and the close_notify decrypts",
            ClosedThenWritten);
        runner.Test("tls abort (BoringSSL): Abort() of a connection its TLS reader's dispose ended for the handler, a read parked, still ends it: what was flushed, then a bare FIN, the handler still running",
            ReaderDisposedThenAborted);

        runner.Test("tls abort: a TLS pipe kept past its connection's life aborts nothing: its cancels leave the object's next life serving", () =>
        {
            (string certPath, string keyPath) = TestCert.Ensure();
            var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath };
            var pipes = new ConcurrentQueue<(TcpConnection Conn, TlsConnectionDualPipe Pipe)>();
            var ended = new SemaphoreSlim(0);   // not disposed: the second client's handler releases it after the test has ended
            (int port, Reactor reactor, _) = TestServer.StartConfigured(EchoHandler(pipes, ended), Config, r => TlsService.Start(r, options));
            Assert.True(ended.Wait(5_000), "the harness's probe never ended");   // so the pool is the clients' alone

            TlsConnectionDualPipe old;
            TcpConnection conn;
            using (Tls first = Tls.Connect(port))
            {
                Assert.Equal("first", first.Exchange("first"));
                (conn, old) = pipes.Last();
            }
            Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 5_000), "the first connection was never let go");

            using Tls second = Tls.Connect(port);
            Assert.Equal("second", second.Exchange("second"));
            (TcpConnection again, _) = pipes.Last();
            Assert.True(ReferenceEquals(conn, again), "the next connection is another object, so this proves nothing");

            old.Input.CancelPendingRead();     // from the test's thread, for a life that has ended
            old.Output.CancelPendingFlush();
            Moves.On(reactor, () => { });      // behind the two aborts in the reactor's queue: they have run

            Assert.Equal("third", second.Exchange("third"));
            Assert.True(!again.IsClosed, "the next life was closed");
        });

        // Under kTLS receive the dispose ends a read parked on the connection, and the pooled object's next life has one
        // parked too: a pipe kept past its life, disposed again there, has to leave it alone.
        runner.Test("tls pipe (kTLS both ways): a pipe kept past its connection's life, disposed again in the next one, ends nothing there: its read parked serves on", () =>
        {
            (string certPath, string keyPath) = TestCert.Ensure();
            var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = true, KernelRx = true };
            var pipes = new ConcurrentQueue<(TcpConnection Conn, TlsConnectionDualPipe Pipe)>();
            var ended = new SemaphoreSlim(0);   // not disposed: the second client's handler releases it after the test has ended
            (int port, Reactor reactor, _) = TestServer.StartConfigured(EchoHandler(pipes, ended), Config, r => TlsService.Start(r, options));
            Assert.True(ended.Wait(5_000), "the harness's probe never ended");   // so the pool is the clients' alone

            TlsConnectionDualPipe old;
            TcpConnection conn;
            using (Tls first = Tls.Connect(port))
            {
                Assert.Equal("first", first.Exchange("first"));
                (conn, old) = pipes.Last();
            }
            Assert.True(SpinWait.SpinUntil(() => Moves.LiveOn(reactor) == 0, 5_000), "the first connection was never let go");

            using Tls second = Tls.Connect(port);
            Assert.Equal("second", second.Exchange("second"));
            (TcpConnection again, TlsConnectionDualPipe current) = pipes.Last();
            Assert.True(ReferenceEquals(conn, again), "the next connection is another object, so this proves nothing");
            Assert.True(current.Input is TlsProloguePipeReader, "the next life isn't on kTLS receive, so this proves nothing");
            Assert.True(SpinWait.SpinUntil(() => Moves.ReadParkedOf(again), 5_000), "the next life's handler never waited in a read");

            Assert.True(Task.Run(async () => await old.DisposeAsync()).Wait(5_000), "the kept pipe's dispose never ended");

            Assert.Equal("third", second.Exchange("third"));
            Assert.True(!again.IsClosed, "the next life was closed");
        }, skip: !ktls);
    }

    // 8 MiB flushed through the pipe to a client reading slowly; the test aborts the connection, TcpConnection.Abort(), once
    // the client has read 1 MiB. The handler then writes and flushes 1 KiB more, and disposes the pipe once the aborted
    // send is over, off the reactor and back, so the send's completion can come in between: its dispose then finds nothing
    // in flight, with the FIN still waiting for the tick. (The review of #735.)
    private static void AbortMidFlush(bool kernelTx)
    {
        var disposed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        TlsConnectionDualPipe pipe = Serve(kernelTx, out Task<bool> kernelTxRan, async (pipe, connection) =>
        {
            pipe.Output.Write(new byte[Body]);
            await pipe.Output.FlushAsync();   // let go by the abort, the send still out
            bool outAtRelease = Moves.FlushOutstandingOf(connection);

            pipe.Output.Write(new byte[1024]);
            await pipe.Output.FlushAsync();

            for (int i = 0; i < 5_000 && Moves.FlushOutstandingOf(connection); i++)
            {
                await Task.Delay(1);
                await new ReactorSwitch(connection.RingHost);
            }
            disposed.TrySetResult($"released with the send out {outAtRelease}, send over at dispose {!Moves.FlushOutstandingOf(connection)}, "
                + $"FIN still to come at dispose {!Moves.WriteShutdownDoneOf(connection)}");
        }, out Client client);

        using (client)
        {
            (long got, string end, bool closeNotify) = client.ReadToEnd(atBytes: 1024 * 1024, then: () =>
            {
                if (!Moves.FlushOutstandingOf(pipe.Connection))
                {
                    throw new SkipException("the socket took the whole body before the client read 1 MiB, so no flush was out at the abort");
                }
                pipe.Connection.Abort();
            });

            Assert.True(kernelTxRan.Wait(5_000) && kernelTxRan.Result == kernelTx, $"the session ran {(kernelTxRan.Result ? "kTLS TX" : "BoringSSL")}, not what the test asked for");
            Assert.True(disposed.Task.Wait(5_000), "the handler never disposed its pipe");
            Assert.Equal($"{Body} bytes, then the end, no close_notify [released with the send out True, send over at dispose True, FIN still to come at dispose True]",
                $"{got} bytes, then {end}, {(closeNotify ? "a close_notify" : "no close_notify")} [{disposed.Task.Result}]");
        }
    }

    // A connection closed for its handler without an abort (MarkClosed, as a reader's dispose with a read parked does): what
    // is written and flushed after the close is dropped before it is encrypted, so the session's sequence is whole, and the
    // close_notify the dispose still sends decrypts. (The re-review of #735.)
    private static void ClosedThenWritten()
    {
        var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        Serve(kernelTx: false, out Task<bool> _, async (pipe, connection) =>
        {
            pipe.Output.Write(new byte[64 * 1024]);
            await pipe.Output.FlushAsync();
            connection.MarkClosed();
            pipe.Output.Write(new byte[1024]);
            FlushResult late = await pipe.Output.FlushAsync();
            report.TrySetResult($"late flush completed {late.IsCompleted}");
        }, out Client client);

        using (client)
        {
            (long got, string end, bool closeNotify) = client.ReadToEnd();
            Assert.True(report.Task.Wait(5_000), "the handler never got past its late flush");
            Assert.Equal("65536 bytes, then the end, a close_notify [late flush completed True]",
                $"{got} bytes, then {end}, {(closeNotify ? "a close_notify" : "no close_notify")} [{report.Task.Result}]");
        }
    }

    // The reader's dispose ends a read left parked by marking the connection closed, which leaves its write side open: the
    // end is still to be decided. Abort() decides it, as for any connection its handler holds: the FIN now, not when the
    // handler returns, which here waits for the client to have its end.
    private static void ReaderDisposedThenAborted()
    {
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        Serve(kernelTx: false, out Task<bool> _, async (pipe, connection) =>
        {
            pipe.Output.Write(new byte[64 * 1024]);
            await pipe.Output.FlushAsync();
            _ = pipe.Input.ReadAsync().AsTask();   // parked: the client sends nothing more
            await ((IAsyncDisposable)pipe.Input).DisposeAsync();
            report.TrySetResult($"closed {connection.IsClosed}, write side ended {WriteSideEndedOf(connection)}");
            connection.Abort();
            await ended.Task.WaitAsync(TimeSpan.FromSeconds(15));
        }, out Client client);

        using (client)
        {
            (long got, string end, bool closeNotify) = client.ReadToEnd();
            ended.TrySetResult();
            Assert.True(report.Task.Wait(5_000), "the handler never disposed its reader");
            Assert.Equal("65536 bytes, then the end, no close_notify [closed True, write side ended False]",
                $"{got} bytes, then {end}, {(closeNotify ? "a close_notify" : "no close_notify")} [{report.Task.Result}]");
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "get_WriteSideEnded")]
    private static extern bool WriteSideEndedOf(TcpConnection conn);

    // 64 KiB flushed and read, then the pipe disposed, with nothing aborted: the client gets its close_notify.
    private static void CleanClose(bool kernelTx)
    {
        Serve(kernelTx, out Task<bool> _, async (pipe, _) =>
        {
            pipe.Output.Write(new byte[64 * 1024]);
            await pipe.Output.FlushAsync();
        }, out Client client);

        using (client)
        {
            (long got, string end, bool closeNotify) = client.ReadToEnd();
            Assert.Equal("65536 bytes, then the end, a close_notify", $"{got} bytes, then {end}, {(closeNotify ? "a close_notify" : "no close_notify")}");
        }
    }

    // A TLS server whose handler, once the client has said "go", runs answer and then disposes its pipe. Returns the pipe of
    // the client's connection, and the client.
    private static TlsConnectionDualPipe Serve(bool kernelTx, out Task<bool> kernelTxRan, Func<TlsConnectionDualPipe, TcpConnection, Task> answer, out Client client)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx };
        var serving = new TaskCompletionSource<TlsConnectionDualPipe>(TaskCreationOptions.RunContinuationsAsynchronously);
        var ran = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        kernelTxRan = ran.Task;
        var config = new ServerConfig
        {
            RecvBufferSize = 4096,
            RecvSlots = 256,
            Tcp = new TcpOptions { WriteSlabSize = 64 * 1024, PoolMax = 64, RecvQueueEntries = 64, ReadTimeoutMs = 0, SendTimeoutMs = 0 },
        };

        int port = TestServer.StartConfigured(async connection =>
        {
            TlsSession? session = null;
            TlsConnectionDualPipe? pipe = null;
            try
            {
                session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
                ran.TrySetResult(session.KernelTx);
                pipe = new TlsConnectionDualPipe(connection, session);
                ReadResult asked = await pipe.Input.ReadAsync();
                pipe.Input.AdvanceTo(asked.Buffer.End);
                serving.TrySetResult(pipe);
                await answer(pipe, connection);
            }
            catch
            {
                // the harness's listen probe fails the handshake
            }
            finally
            {
                if (pipe is not null)
                {
                    await pipe.DisposeAsync();
                }
                else
                {
                    session?.Dispose();
                }
            }
        }, config, r => TlsService.Start(r, options)).Port;

        client = Client.Connect(port);
        client.Send("go"u8);
        Assert.True(serving.Task.Wait(5_000), "the handler never started");
        return serving.Task.Result;
    }

    // An SslStream client over a stream that keeps every byte the socket gave it, to tell from the records whether the
    // server ended with a close_notify: a small record after the data, whose records here are all full-size.
    private sealed class Client : IDisposable
    {
        private readonly TcpClient _tcp;
        private readonly Recorder _raw;
        private readonly SslStream _ssl;

        private Client(TcpClient tcp, Recorder raw, SslStream ssl)
        {
            _tcp = tcp;
            _raw = raw;
            _ssl = ssl;
        }

        public static Client Connect(int port)
        {
            var tcp = new TcpClient { ReceiveBufferSize = 64 * 1024 };
            tcp.Connect("127.0.0.1", port);
            var raw = new Recorder(tcp.GetStream());
            var ssl = new SslStream(raw, leaveInnerStreamOpen: false, (_, _, _, _) => true);
            ssl.AuthenticateAsClient(new SslClientAuthenticationOptions { TargetHost = "localhost" });
            tcp.ReceiveTimeout = 10_000;
            return new Client(tcp, raw, ssl);
        }

        public void Send(ReadOnlySpan<byte> bytes) => _ssl.Write(bytes);

        // Reads slowly to the end, running then once atBytes have come; the bytes, how it ended, and whether the last
        // record was a close_notify.
        public (long Got, string End, bool CloseNotify) ReadToEnd(long atBytes = long.MaxValue, Action? then = null)
        {
            long got = 0;
            string end = "the end";
            var buffer = new byte[64 * 1024];
            try
            {
                while (true)
                {
                    if (then is not null && got >= atBytes)
                    {
                        then();
                        then = null;
                    }

                    int n = _ssl.Read(buffer);
                    if (n == 0)
                    {
                        break;
                    }
                    got += n;
                    Thread.Sleep(2);
                }
            }
            catch (Exception e) when (e is not SkipException)
            {
                end = $"{e.GetType().Name}: {e.Message} ({e.InnerException?.Message})";
            }

            return (got, end, _raw.EndsWithAlert());
        }

        public void Dispose()
        {
            _ssl.Dispose();
            _tcp.Dispose();
        }
    }

    // Passes a stream through, keeping what was read.
    private sealed class Recorder(Stream inner) : Stream
    {
        private readonly MemoryStream _read = new();

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            int n = inner.Read(buffer);
            _read.Write(buffer[..n]);
            return n;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int n = await inner.ReadAsync(buffer, cancellationToken);
            _read.Write(buffer.Span[..n]);
            return n;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            => ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);
        public override void Write(ReadOnlySpan<byte> buffer) => inner.Write(buffer);
        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) => inner.WriteAsync(buffer, cancellationToken);
        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) => inner.WriteAsync(buffer, offset, count, cancellationToken);
        public override void Flush() => inner.Flush();
        public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();

        // Whether the last whole record read is an alert: one of type 21 (TLS 1.2), or a TLS 1.3 record far smaller than
        // the full-size data records before it. A close_notify is the one alert sent here.
        public bool EndsWithAlert()
        {
            byte[] raw = _read.GetBuffer();
            int length = (int)_read.Length;
            int type = -1, size = -1;
            for (int offset = 0; offset + 5 <= length;)
            {
                int recordSize = (raw[offset + 3] << 8) | raw[offset + 4];
                if (offset + 5 + recordSize > length)
                {
                    break;
                }
                type = raw[offset];
                size = recordSize;
                offset += 5 + recordSize;
            }
            return type == 21 || (type == 23 && size < 64);
        }
    }

    // Echoes what the client sends through a TlsConnectionDualPipe until the connection ends; each pipe is kept.
    private static Func<TcpConnection, Task> EchoHandler(ConcurrentQueue<(TcpConnection, TlsConnectionDualPipe)> pipes, SemaphoreSlim ended)
        => async connection =>
        {
            Reactor reactor = connection.Reactor;
            TlsSession? session = null;
            TlsConnectionDualPipe? pipe = null;
            try
            {
                session = await reactor.GetService<TlsService>()!.AcceptAsync(connection);
                pipe = new TlsConnectionDualPipe(connection, session);
                pipes.Enqueue((connection, pipe));
                while (true)
                {
                    ReadResult read = await pipe.Input.ReadAsync();
                    foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                    {
                        pipe.Output.Write(segment.Span);
                    }
                    pipe.Input.AdvanceTo(read.Buffer.End);
                    if (read.IsCompleted || read.IsCanceled)
                    {
                        break;
                    }
                    if ((await pipe.Output.FlushAsync()).IsCompleted)
                    {
                        break;
                    }
                }
            }
            catch
            {
                // Harness port probes fail the handshake, and a client that leaves mid-record faults the read.
            }
            finally
            {
                if (pipe is not null)
                {
                    await pipe.DisposeAsync();
                }
                else
                {
                    session?.Dispose();
                }
                ended.Release();
            }
        };

    private sealed class Tls : IDisposable
    {
        private readonly TcpClient _client;
        private readonly SslStream _ssl;

        private Tls(TcpClient client, SslStream ssl)
        {
            _client = client;
            _ssl = ssl;
        }

        public static Tls Connect(int port)
        {
            var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            var ssl = new SslStream(client.GetStream(), leaveInnerStreamOpen: false, (_, _, _, _) => true);
            ssl.AuthenticateAsClient(new SslClientAuthenticationOptions { TargetHost = "localhost" });
            client.ReceiveTimeout = 5_000;
            return new Tls(client, ssl);
        }

        public string Exchange(string message)
        {
            _ssl.Write(Encoding.ASCII.GetBytes(message));
            var buffer = new byte[message.Length];
            for (int got = 0; got < buffer.Length;)
            {
                int n = _ssl.Read(buffer, got, buffer.Length - got);
                Assert.True(n > 0, $"closed after {got} of {buffer.Length} bytes");
                got += n;
            }
            return Encoding.ASCII.GetString(buffer);
        }

        public void Dispose()
        {
            _ssl.Dispose();
            _client.Dispose();
        }
    }
}
