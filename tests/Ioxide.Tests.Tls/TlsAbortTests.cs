using System.Buffers;
using System.IO.Pipelines;
using System.Collections.Concurrent;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// The TLS pipes' cancels abort the connection for the life the pipe was made for (#673): a pipe kept past that life
/// aborts nothing.
/// </summary>
internal static class TlsAbortTests
{
    private static readonly ServerConfig Config = new()
    {
        RecvBufferSize = 4096,
        RecvSlots = 256,
        Tcp = new TcpOptions { WriteSlabSize = 16 * 1024, PoolMax = 64, RecvQueueEntries = 64 },
    };

    public static void Register(Runner runner)
    {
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
