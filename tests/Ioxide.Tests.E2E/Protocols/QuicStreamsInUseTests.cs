using System.Diagnostics;
using ioxide;
using ioxide.http3;
using ioxide.nghttp3;
using ioxide.ngtcp2;
using static Ioxide.Tests.H3UnansweredTests;

namespace Ioxide.Tests;

/// <summary>
/// Streams that close while the server still works on them, cancelled by the client or answered. They keep their place among
/// those the client may have open: a client that keeps asking waits, and nothing it asks for is refused.
/// H3UnansweredTests has which streams the HTTP/3 stacks call in use.
/// </summary>
internal static class QuicStreamsInUseTests
{
    // The streams a client may have open.
    private const int Streams = 1024;

    public static void Register(Runner runner)
    {
        runner.Test("quic: a client that cancels streams in use can open one more for each the server is done with", () =>
        {
            var server = new Server();
            using CreditProbeClient client = Connect(server.Handle, "echo");

            // The ones the server is done with before they close return their place then.
            const int Answered = 150;
            for (int i = 0; i < Answered; i++)
            {
                Assert.True(client.TrySendAll(client.TryOpenBidi(), "answer"u8.ToArray(), timeoutMs: 10_000), "a stream took nothing");
                PumpUntil(client, () => client.FinCount == 2 * (i + 1), $"stream {i} was not answered, or the server's own did not end");
            }
            Assert.True(client.TrySendAll(client.TryOpenUni(), "q"u8.ToArray(), timeoutMs: 10_000), "the unidirectional stream took nothing");
            PumpUntil(client, () => client.ClosedCount == 2 * Answered + 1 && server.Seen == Answered + 1, "the first streams did not all close");
            client.Pump(waitMs: 50);

            OpenAll(client, "q"u8.ToArray(), fin: false, () => server.Seen - Answered - 1);
            const long First = 4 * Answered;

            // The client has nothing left to say, so the server tells it on its own.
            server.OnReactor(conn => conn.SetStreamInUse(First, false));
            AssertCanOpen(client, 1, "the server was done with one");

            bool marked = true;
            server.OnReactor(conn =>
            {
                marked = conn.SetStreamInUse(First, true);   // gone, and none of the server's business any more
                conn.SetStreamInUse(First + 4, true);        // still at work on this one, and then done
                conn.SetStreamInUse(First + 4, false);
                conn.SetStreamInUse(First + 8, false);
            });
            Assert.True(!marked, "a stream that is gone could be marked");
            AssertCanOpen(client, 2, "the server was done with two more");

            // The client has three open now, so when the server is done with the others that leaves those.
            server.OnReactor(conn =>
            {
                for (long i = 3; i < Streams; i++)
                {
                    conn.SetStreamInUse(First + 4 * i, false);
                }
            });
            AssertCanOpen(client, Streams - 3, "the server was done with all of them");
            AssertCanOpen(client, 100, "none of its unidirectional streams is open, and those the server opened are no business of its limit", uni: true);
        });

        runner.Test("quic: a server that is done with a client's streams only once the connection is closed can say so", () =>
        {
            var server = new Server();
            using CreditProbeClient client = Connect(server.Handle, "echo");
            OpenAll(client, "q"u8.ToArray(), fin: false, () => server.Seen);
            server.OnReactor(conn =>
            {
                conn.Close(0);
                conn.SetStreamInUse(0, false);
                conn.SetStreamInUse(4, true);
            });
        });

        runner.Test("quic: a server can say as a stream closes that it is done with it, or still at work on it", () =>
        {
            var server = new Server();
            using CreditProbeClient client = Connect(server.Handle, "echo", static engine => new DecidesAtClose(engine));
            foreach (int i in new[] { 0, 1 })
            {
                long stream = client.TryOpenBidi();
                Assert.True(client.TrySendAll(stream, "q"u8.ToArray(), timeoutMs: 10_000, fin: false), $"stream {stream} took nothing");
                PumpUntil(client, () => server.Seen == i + 1, $"the server did not get stream {stream}");
                client.Cancel(stream);
            }
            PumpUntil(client, () => client.ClosedCount == 2, "the two streams did not close");
            AssertCanOpen(client, Streams - 1, "the server is at work on one");

            server.OnReactor(static conn => conn.SetStreamInUse(DecidesAtClose.StillInUse, false));
            AssertCanOpen(client, 1, "the server was done with that one too");
        });

        foreach (string stack in new[] { "http3", "nghttp3" })
        foreach (bool withReader in new[] { false, true })
        foreach (bool withWriter in new[] { false, true })
        foreach (string ending in !withWriter ? ["cancelled"] : stack == "http3" ? ["cancelled", "answered"] : new[] { "cancelled", "answered", "reset" })
        {
            bool reader = withReader, writer = withWriter;
            string form = $"{(reader ? "a body reader" : "the whole request")}, {(writer ? "a response writer" : "a whole response")}";
            runner.Test($"{stack}/streams in use ({form}): a client whose requests are all {ending} waits for the handlers that run on, and is refused nothing", () =>
            {
                var handlers = new Handlers { Ending = ending };
                using CreditProbeClient client = Connect(conn => handlers.Serve(conn, stack, reader, writer), "h3");

                OpenAll(client, Get, fin: true, () => handlers.Started, ending switch
                {
                    "answered" => () => client.FinCount,
                    "reset" => () => client.Resets.Count,
                    _ => null,
                });
                Assert.True(client.Resets.Values.All(static code => code == 0x10c), $"the server reset streams with 0x{string.Join(", 0x", client.Resets.Values.Distinct().Select(static c => $"{c:x}"))}");

                handlers.EndAll();
                AssertServed(client, AssertCanOpen(client, Streams, "the handlers ended"));
            });
        }

        // The server's side ends first here, so the end of the request closes the stream: a handler would start on one that is gone.
        foreach (string stack in new[] { "http3", "nghttp3" })
        foreach (bool withReader in new[] { false, true })
        {
            bool reader = withReader;
            runner.Test($"{stack}/streams in use ({(reader ? "a body reader" : "the whole request")}): a request whose end closes its stream has no handler, and its place goes back once", () =>
            {
                var handlers = new Handlers { Ending = "cancelled" };
                using CreditProbeClient client = Connect(conn => handlers.Serve(conn, stack, reader, writer: false), "h3");
                byte[] request = Get;
                const int Requests = 3;
                for (int i = 0; i < Requests; i++)
                {
                    long stream = client.TryOpenBidi();
                    Assert.True(client.TrySendAll(stream, request[..1], timeoutMs: 10_000, fin: false), $"stream {stream} took nothing");
                    client.RefuseAnswer(stream);
                    PumpUntil(client, () => client.Resets.ContainsKey(stream), $"the server did not end its side of stream {stream}");
                    for (var sinceReset = Stopwatch.StartNew(); sinceReset.ElapsedMilliseconds < 50;)
                    {
                        client.Pump(waitMs: 5);
                    }
                    client.Pump(waitMs: 0);   // past the 25 ms it may hold an ACK back: the server learns that its reset is in ahead of the rest
                    Assert.True(client.TrySendAll(stream, request[1..], timeoutMs: 10_000), $"stream {stream} did not take the rest");
                }
                PumpUntil(client, () => client.ClosedCount == Requests, "the streams did not close");
                long next = AssertCanOpen(client, Streams, "none is open");
                Assert.Equal(0, handlers.Started);

                handlers.EndAll();
                AssertServed(client, next);
            });
        }
    }

    // Opens streams, and once the server has them cancels them, or waits for the server to end them. It can open Streams of them, and no more.
    private static void OpenAll(CreditProbeClient client, byte[] request, bool fin, Func<int> seen, Func<int>? ended = null)
    {
        int opened = 0;
        for (var last = Stopwatch.StartNew(); opened <= Streams && last.ElapsedMilliseconds < (opened < Streams ? 5000 : 300);)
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
            if (ended is null)
            {
                batch.ForEach(client.Cancel);
            }
            else
            {
                PumpUntil(client, () => ended() == opened, $"the server did not end all {opened} streams");
            }
            client.Pump(waitMs: 1);
            last.Restart();
        }
        Assert.True(opened == Streams, $"the client could open {opened} streams, expected {Streams}");
    }

    // Exactly as many, and not one more a while later. It sends nothing on them: they stay open. Returns the last one.
    private static long AssertCanOpen(CreditProbeClient client, int streams, string when, bool uni = false)
    {
        int opened = 0;
        long stream = -1;
        for (var last = Stopwatch.StartNew(); last.ElapsedMilliseconds < (opened < streams ? 5000 : 200);)
        {
            client.Pump(waitMs: 1);
            for (long next; (next = uni ? client.TryOpenUni() : client.TryOpenBidi()) >= 0;)
            {
                opened++;
                stream = next;
                last.Restart();
            }
        }
        Assert.True(opened == streams, $"{when}: the client could open {opened} streams, expected {streams}");
        return stream;
    }

    private static void AssertServed(CreditProbeClient client, long stream)
    {
        Assert.True(client.TrySendAll(stream, Get, timeoutMs: 10_000), "the next request was not taken");
        PumpUntil(client, () => client.TryGetEcho(stream, out _, out _, out bool fin) && fin, "the next request was not answered");
    }

    private static CreditProbeClient Connect(Func<QuicConnection, Task> handle, string alpn, Func<QuicEngine, QuicEngineConnection>? accept = null)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var engine = TestServer.Own(new QuicEngine(certPath, keyPath, cidLength: 8, alpn: [alpn]));
        var client = new CreditProbeClient("127.0.0.1", TestServer.StartDatagram(
            onDatagram: null,
            quicFactory: accept is null ? engine.CreateFactory() : engine.CreateFactory(_ => accept(engine)),
            quicHandle: handle).UdpPort);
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

    /// <summary>A raw handler that calls every bidirectional stream in use. It is done with those that ask for an answer once that is sent, and opens a stream of its own for each, with the rest when the test says so.</summary>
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
            conn.SetStreamPaced(item.StreamId, true);    // a mark beside the other one, which stays as it is
            conn.SetStreamPaced(item.StreamId, false);
            if (item.AsSpan().SequenceEqual("answer"u8))
            {
                conn.SendStream(item.StreamId, "a"u8, fin: true);
                conn.SetStreamInUse(item.StreamId, false);
                conn.SendStream(conn.OpenUniStream(), "a"u8, fin: true);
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

    /// <summary>Done with every stream as it closes, but for one.</summary>
    private sealed class DecidesAtClose(QuicEngine engine) : QuicEngineConnection(engine)
    {
        public const long StillInUse = 4;

        protected override void OnStreamClosed(long streamId, ulong appErrorCode) => SetStreamInUse(streamId, streamId == StillInUse);
    }

    /// <summary>Handlers that wait until all are told to end; the ones that start later answer at once.</summary>
    private sealed class Handlers
    {
        private readonly TaskCompletionSource _end = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _started;

        public int Started => Volatile.Read(ref _started);

        /// <summary>How a request ends ahead of its handler: "cancelled" by the client, or "answered" or "reset" by the handler, which waits then.</summary>
        public required string Ending;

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
                ValueTask Managed(Http3ResponseWriter to) => Streamed(() => to.WriteHeaders(new Http3Response { Status = 200 }), to.CompleteAsync);
                return (reader, writer) switch
                {
                    (false, false) => http3.RunAsync((Http3Request _) => Whole(Http3Response.Text("ok"))),
                    (true, false)  => http3.RunAsync((Http3Request _, Http3BodyReader _) => Whole(Http3Response.Text("ok"))),
                    (false, true)  => http3.RunAsync((Http3Request _, Http3ResponseWriter to) => Managed(to)),
                    _              => http3.RunAsync((_, _, to) => Managed(to)),
                };
            }

            var nghttp3 = new Nghttp3Connection(conn);
            ValueTask Native(Nghttp3ResponseWriter to) => Streamed(() => to.WriteHeaders(new Nghttp3Response { Status = 200 }), to.CompleteAsync, () => to.ResetStreamAsync(Nghttp3ErrorCode.RequestCancelled));
            return (reader, writer) switch
            {
                (false, false) => nghttp3.RunAsync((Nghttp3Request _) => Whole(Nghttp3Response.Text("ok"))),
                (true, false)  => nghttp3.RunAsync((Nghttp3Request _, Nghttp3BodyReader _) => Whole(Nghttp3Response.Text("ok"))),
                (false, true)  => nghttp3.RunAsync((Nghttp3Request _, Nghttp3ResponseWriter to) => Native(to)),
                _              => nghttp3.RunAsync((_, _, to) => Native(to)),
            };
        }

        private async ValueTask Streamed(Action writeHeaders, Func<ValueTask> complete, Func<ValueTask>? reset = null)
        {
            bool waitsLast = Ending != "cancelled" && !_end.Task.IsCompleted;
            if (!waitsLast)
            {
                await Run();
            }
            if (waitsLast && Ending == "reset")
            {
                await reset!();
            }
            else
            {
                writeHeaders();
                await complete();
            }
            if (waitsLast)
            {
                await Run();
            }
        }

        private Task Run()
        {
            Interlocked.Increment(ref _started);
            return _end.Task;
        }
    }
}
