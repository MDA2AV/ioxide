using System.Diagnostics;
using ioxide;
using ioxide.http3;
using ioxide.nghttp3;
using ioxide.ngtcp2;
using static Ioxide.Tests.H3FieldSectionTests;

namespace Ioxide.Tests;

/// <summary>
/// Streams a client cancels while the server still works on them. They close, but keep their place among those the client
/// may have open, all except the first 100: a client that keeps cancelling waits, and nothing it asks for is refused.
/// H3UnansweredTests has which streams the HTTP/3 stacks call in use.
/// </summary>
internal static class QuicStreamsInUseTests
{
    // The streams a client may have open, and how many more it gets for the ones it cancels in use.
    private const int Streams = 1024;
    private const int Allowance = 100;

    public static void Register(Runner runner)
    {
        runner.Test("quic: a client that cancels streams in use gets 100 more, and then one for each the server is done with", () =>
        {
            var server = new Server();
            using CreditProbeClient client = Connect(server.Handle, "echo");

            // The ones the server is done with before they close return their place then, and use up none of the 100.
            const int Answered = 150;
            for (int i = 0; i < Answered; i++)
            {
                Assert.True(client.TrySendAll(client.TryOpenBidi(), "answer"u8.ToArray(), timeoutMs: 10_000), "a stream took nothing");
                PumpUntil(client, () => client.FinCount == i + 1, $"stream {i} was not answered");
            }
            Assert.True(client.TrySendAll(client.TryOpenUni(), "q"u8.ToArray(), timeoutMs: 10_000), "the unidirectional stream took nothing");
            PumpUntil(client, () => client.ClosedCount == Answered + 1 && server.Seen == Answered + 1, "the first streams did not all close");
            client.Pump(waitMs: 50);

            OpenAndCancel(client, Streams + Allowance, "q"u8.ToArray(), fin: false, () => server.Seen - Answered - 1);
            const long First = 4 * Answered;

            // The client has nothing left to say, so the server tells it on its own.
            server.OnReactor(conn => conn.SetStreamInUse(First, false));
            AssertCanOpen(client, 1, "the server was done with one");

            server.OnReactor(conn =>
            {
                conn.SetStreamInUse(First, false);      // done with it already
                conn.SetStreamInUse(400_000, false);    // never at work on this one
                conn.SetStreamInUse(First + 4, true);   // still at work on this one, and then done
                conn.SetStreamInUse(First + 4, false);
                conn.SetStreamInUse(First + 8, false);
            });
            AssertCanOpen(client, 2, "the server was done with two more");

            // Those three are open now, so when the server is done with all of them that leaves the others.
            server.OnReactor(conn =>
            {
                for (long i = 0; i < Streams + Allowance; i++)
                {
                    conn.SetStreamInUse(First + 4 * i, false);
                }
            });
            AssertCanOpen(client, Streams - 3, "the server was done with all of them");
        });

        runner.Test("quic: a server that is done with a client's streams only once the connection is closed can say so", () =>
        {
            var server = new Server();
            using CreditProbeClient client = Connect(server.Handle, "echo");
            OpenAndCancel(client, Streams + Allowance, "q"u8.ToArray(), fin: false, () => server.Seen);
            server.OnReactor(conn =>
            {
                conn.Close(0);
                conn.SetStreamInUse(0, false);
                conn.SetStreamInUse(4, true);
            });
        });

        foreach (string stack in new[] { "http3", "nghttp3" })
        foreach (bool withReader in new[] { false, true })
        foreach (bool withWriter in new[] { false, true })
        {
            bool reader = withReader, writer = withWriter;
            string form = $"{(reader ? "a body reader" : "the whole request")}, {(writer ? "a response writer" : "a whole response")}";
            runner.Test($"{stack}/streams in use ({form}): a client that cancels what it asks for waits for the handlers, and none of it is refused", () =>
            {
                var handlers = new Handlers();
                using CreditProbeClient client = Connect(conn => handlers.Serve(conn, stack, reader, writer), "h3");

                OpenAndCancel(client, Streams + Allowance, Headers(Get), fin: true, () => handlers.Started);
                Assert.True(client.Resets.Values.All(static code => code == 0x10c), $"the server reset streams with 0x{string.Join(", 0x", client.Resets.Values.Distinct().Select(static c => $"{c:x}"))}");

                handlers.EndAll();
                long next = -1;
                PumpUntil(client, () => (next = client.TryOpenBidi()) >= 0, "the handlers ended, and the client can still not open a stream");
                Assert.True(client.TrySendAll(next, Headers(Get), timeoutMs: 10_000), "the next request was not taken");
                PumpUntil(client, () => client.TryGetEcho(next, out _, out _, out bool fin) && fin, "the next request was not answered");
            });
        }
    }

    // Opens streams and cancels each once the server has it. The server lets it open exactly as many, and no more.
    private static void OpenAndCancel(CreditProbeClient client, int streams, byte[] request, bool fin, Func<int> seen)
    {
        int opened = 0;
        for (var last = Stopwatch.StartNew(); opened <= streams && last.ElapsedMilliseconds < (opened < streams ? 5000 : 300);)
        {
            var batch = new List<long>();
            for (long stream; batch.Count < 32 && (stream = client.TryOpenBidi()) >= 0;)
            {
                batch.Add(stream);
                Assert.True(client.TrySendAll(stream, request, timeoutMs: 10_000, fin), $"stream {stream} took nothing");
            }
            if (batch.Count == 0)
            {
                client.Pump(waitMs: 1);
                continue;
            }

            opened += batch.Count;
            PumpUntil(client, () => seen() == opened, $"the server has {seen()} of {opened} streams");
            foreach (long stream in batch)
            {
                client.Cancel(stream);
            }
            client.Pump(waitMs: 1);
            last.Restart();
        }
        Assert.True(opened == streams, $"a client that cancels what it opens could open {opened} streams, expected {streams}");
    }

    // Exactly as many, and not one more a while later. It sends nothing on them: they stay open.
    private static void AssertCanOpen(CreditProbeClient client, int streams, string when)
    {
        int opened = 0;
        for (var last = Stopwatch.StartNew(); last.ElapsedMilliseconds < (opened < streams ? 5000 : 200);)
        {
            client.Pump(waitMs: 1);
            while (client.TryOpenBidi() >= 0)
            {
                opened++;
                last.Restart();
            }
        }
        Assert.True(opened == streams, $"{when}: the client could open {opened} streams, expected {streams}");
    }

    private static CreditProbeClient Connect(Func<QuicConnection, Task> handle, string alpn)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var engine = TestServer.Own(new QuicEngine(certPath, keyPath, cidLength: 8, alpn: [alpn]));
        var client = new CreditProbeClient("127.0.0.1", TestServer.StartDatagram(onDatagram: null, quicFactory: engine.CreateFactory(), quicHandle: handle).UdpPort);
        client.Connect(alpn);
        Assert.True(client.CompleteHandshake(timeoutMs: 5000), "handshake did not complete");
        return client;
    }

    private static void PumpUntil(CreditProbeClient client, Func<bool> done, string otherwise)
    {
        long deadline = Environment.TickCount64 + 10_000;
        while (!done())
        {
            Assert.True(Environment.TickCount64 < deadline, otherwise);
            client.Pump(waitMs: 1);
        }
    }

    /// <summary>A raw handler that calls every bidirectional stream in use. It is done with those that ask for an answer once that is sent, with the rest when the test says so.</summary>
    private sealed class Server
    {
        private QuicConnection? _conn;
        private int _seen;

        public int Seen => Volatile.Read(ref _seen);

        public async Task Handle(QuicConnection conn)
        {
            _conn = conn;
            while (true)
            {
                QuicRecvSnapshot snap = await conn.ReadAsync();
                while (conn.TryGetDelivery(in snap, out QuicRecvRing.Delivery item))
                {
                    if (item.Kind == QuicStreamEvent.Data && item.Len > 0)
                    {
                        Take(conn, item);
                        Interlocked.Increment(ref _seen);
                    }
                    conn.ReturnBuffer(in item);
                }
                if (snap.IsClosed)
                {
                    return;
                }
                conn.ResetRead();
            }
        }

        private static void Take(QuicConnection conn, QuicRecvRing.Delivery item)
        {
            if ((item.StreamId & 0x2) != 0)
            {
                return;
            }
            conn.SetStreamInUse(item.StreamId, true);
            if (item.AsSpan().SequenceEqual("answer"u8))
            {
                conn.SendStream(item.StreamId, "a"u8, fin: true);
                conn.SetStreamInUse(item.StreamId, false);
            }
        }

        public void OnReactor(Action<QuicConnection> action)
        {
            using var done = new ManualResetEventSlim();
            _conn!.Reactor.ScheduleOnReactor(_ =>
            {
                action(_conn);
                done.Set();
            }, null);
            Assert.True(done.Wait(10_000), "the reactor did not run it");
        }
    }

    /// <summary>Handlers that wait until all are told to end; the ones that start later answer at once.</summary>
    private sealed class Handlers
    {
        private readonly TaskCompletionSource _end = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _started;

        public int Started => Volatile.Read(ref _started);

        public void EndAll() => _end.SetResult();

        public Task Serve(QuicConnection conn, string stack, bool reader, bool writer)
        {
            async ValueTask<T> Whole<T>(T answer)
            {
                await Run();
                return answer;
            }

            if (stack == "http3")
            {
                var http3 = new Http3Connection(conn);
                async ValueTask Managed(Http3ResponseWriter to)
                {
                    await Run();
                    to.WriteHeaders(new Http3Response { Status = 200 });
                }
                return (reader, writer) switch
                {
                    (false, false) => http3.RunAsync((Http3Request _) => Whole(Http3Response.Text("ok"))),
                    (true, false)  => http3.RunAsync((Http3Request _, Http3BodyReader _) => Whole(Http3Response.Text("ok"))),
                    (false, true)  => http3.RunAsync((Http3Request _, Http3ResponseWriter to) => Managed(to)),
                    _              => http3.RunAsync((_, _, to) => Managed(to)),
                };
            }

            var nghttp3 = new Nghttp3Connection(conn);
            async ValueTask Native(Nghttp3ResponseWriter to)
            {
                await Run();
                to.WriteHeaders(new Nghttp3Response { Status = 200 });
            }
            return (reader, writer) switch
            {
                (false, false) => nghttp3.RunAsync((Nghttp3Request _) => Whole(Nghttp3Response.Text("ok"))),
                (true, false)  => nghttp3.RunAsync((Nghttp3Request _, Nghttp3BodyReader _) => Whole(Nghttp3Response.Text("ok"))),
                (false, true)  => nghttp3.RunAsync((Nghttp3Request _, Nghttp3ResponseWriter to) => Native(to)),
                _              => nghttp3.RunAsync((_, _, to) => Native(to)),
            };
        }

        private Task Run()
        {
            Interlocked.Increment(ref _started);
            return _end.Task;
        }
    }
}
