using ioxide;
using ioxide.http3;
using ioxide.nghttp3;
using ioxide.ngtcp2;
using ioxide.timer;
using static Ioxide.Tests.H3ErrorCodeTests;
using static Ioxide.Tests.H3FieldSectionTests;

namespace Ioxide.Tests;

/// <summary>
/// Requests whose client resets its own side of the stream, and nothing else: RESET_STREAM alone, which leaves the server's
/// side open. A client sends it when its upload fails, and goes on waiting for the answer. A stream that stays open counts
/// against the 100 a client may have, for as long as the connection lives.
/// </summary>
internal static class H3CutShortTests
{
    private const ulong H3RequestCancelled = 0x010c;
    private const ulong H3RequestIncomplete = 0x010d;

    private static readonly byte[] Upload = [.. Headers(Get), 0x00, .. Varint(1000), .. new byte[100]];

    private static readonly (string Where, byte[] Sent, bool HasHeaders)[] Cuts =
    [
        ("before anything of it", [], false),
        ("in its HEADERS", Headers(Get)[..5], false),
        ("behind its HEADERS", Headers(Get), true),
        ("in its body", Upload, true),
    ];

    public static void Register(Runner runner)
    {
        foreach (string stack in new[] { "http3", "nghttp3" })
        {
            foreach ((bool reader, bool writer) in new[] { (false, false), (false, true), (true, false), (true, true) })
            {
                string form = $"{stack}/cut short ({(reader ? "a body reader" : "the whole request")}, {(writer ? "a response writer" : "a whole response")})";
                runner.Test($"{form}: a request is reset with H3_REQUEST_INCOMPLETE unless a handler has it, which answers", () =>
                {
                    foreach ((string where, byte[] sent, bool hasHeaders) in Cuts)
                    foreach (bool atOnce in new[] { false, true })
                    {
                        var quic = new RecordingQuic();
                        int handled = 0;
                        Task run = Serve(quic, stack, reader, writer, () => handled++);
                        if (sent.Length > 0)
                        {
                            Assert.True(quic.EnqueueStreamData(0, sent, false), "the recv ring rejected the item");
                        }
                        if (!atOnce)
                        {
                            quic.SignalDataArrived();
                        }
                        Reset(quic, 0);

                        bool has = reader && hasHeaders && !atOnce;
                        string what = $"reset {where}{(atOnce ? ", in the same packet" : "")}: {handled} handlers, resets [{string.Join(", ", quic.Resets)}]";
                        Assert.True(handled == (has ? 1 : 0), what);
                        Assert.True(quic.Resets.SequenceEqual(has ? [] : [(0L, H3RequestIncomplete)]), what);
                        Assert.True(quic.Sent.Any(static s => s is { StreamId: 0, Fin: true }) == has, $"{what}, {(has ? "and no answer" : "and an answer")}");
                        Assert.True(!run.IsCompleted && quic.ClosedWith is null, $"{what}, and the connection ended: {run.Status}, 0x{quic.ClosedWith:x}");

                        Assert.True(quic.EnqueueStreamEvent(0, QuicStreamEvent.Closed, 0), "the recv ring rejected the item");
                        quic.SignalDataArrived();
                        Assert.True(quic.Resets.Count == (has ? 0 : 1), $"{what}, and one more once the stream has closed");
                    }
                });
            }

            runner.Test($"{stack}/cut short: control: a unidirectional stream the client resets is no request", () =>
            {
                var quic = new RecordingQuic();
                Task run = Serve(quic, stack, reader: false, writer: false, static () => { });
                Feed(quic, 6, [0x21], fin: false);   // of a type nobody knows (RFC 9114 6.2.3)
                Reset(quic, 6);
                Reset(quic, 10);
                Assert.True(quic.Resets.All(static r => r.Code != H3RequestIncomplete), $"resets [{string.Join(", ", quic.Resets)}]");
                Assert.True(!run.IsCompleted && quic.ClosedWith is null, $"the connection ended: {run.Status}, 0x{quic.ClosedWith:x}");
            });

            foreach (bool withReader in new[] { false, true })
            {
                bool reader = withReader;
                string form = $"{stack}/cut short ({(reader ? "a body reader" : "the whole request")})";

                runner.Test($"{form}: a client that cuts 120 requests short can have 100 open again", () =>
                {
                    using CreditProbeClient client = Connect(conn => Serve(conn, stack, reader, writer: false, static () => { }), "h3");
                    for (int i = 0; i < 120; i++)
                    {
                        long stream = Open(client);
                        byte[] sent = Cuts[i % Cuts.Length].Sent;
                        Assert.True(sent.Length == 0 || client.TrySendAll(stream, sent, timeoutMs: 10_000, fin: false), $"stream {stream} took nothing");
                        client.Reset(stream);
                        client.Pump(waitMs: 1);
                    }
                    for (int i = 0; i < 99; i++)
                    {
                        Open(client);
                    }
                    AssertAnswered(client, 2);
                });

                // RFC 9000 3.2: it takes nothing back. The answer is still owed, or has begun to leave.
                foreach (int waitMs in new[] { 0, 100 })
                {
                    int delay = waitMs;
                    runner.Test($"{form}: a request that arrived whole is answered in full, {(delay > 0 ? "later" : "at once")}, though its client then resets its side", () =>
                    {
                        const int Size = 200_000;   // more than leaves in one go
                        using CreditProbeClient client = Connect(conn => Answering(conn, stack, reader, delay, Size), "h3");
                        for (int i = 0; i < 5; i++)
                        {
                            long stream = Open(client);
                            Assert.True(client.TrySendAll(stream, Headers(Get), timeoutMs: 10_000), $"stream {stream} took nothing");
                            client.Reset(stream);   // ahead of any acknowledgement, or it would not leave at all
                            AssertEnded(client, stream, atLeast: Size);
                        }
                    });
                }
            }

            runner.Test($"{stack}/cut short: 100 uploads whose handlers fail together past their headers leave the connection open", () =>
            {
                Reactor? reactor = null;
                var upstream = new TaskCompletionSource();   // what all of them wait for, as for one database
                int waiting = 0;
                async Task Fail(Func<Task> writeHeaders)
                {
                    await writeHeaders();
                    Interlocked.Increment(ref waiting);
                    await upstream.Task;
                }
                using CreditProbeClient client = Connect(conn =>
                {
                    Volatile.Write(ref reactor, conn.Reactor);
                    return stack == "http3"
                        ? new Http3Connection(conn).RunAsync(async (Http3Request request, Http3BodyReader _, Http3ResponseWriter writer) =>
                        {
                            writer.WriteHeaders(new Http3Response { Status = 200 });
                            if (request.HasBody) await Fail(async () => await writer.FlushAsync());
                        })
                        : new Nghttp3Connection(conn, new Nghttp3Options { OnHandlerFault = static (_, _) => { } }).RunAsync(async (Nghttp3Request request, Nghttp3BodyReader _, Nghttp3ResponseWriter writer) =>
                        {
                            writer.WriteHeaders(new Nghttp3Response { Status = 200 });
                            if (request.HasBody) await Fail(async () => await writer.FlushAsync());
                        });
                }, "h3");

                for (int i = 0; i < 100; i++)
                {
                    Assert.True(client.TrySendAll(Open(client), Upload, timeoutMs: 10_000, fin: false), $"upload {i} was not taken");
                }
                PumpUntil(client, () => Volatile.Read(ref waiting) == 100, "the handlers did not all start");
                AssertEndTogether(client, reactor!, () => upstream.SetException(new IOException("the upstream is gone, for the test")));
                AssertAnswered(client, 0);
            });
        }

        // The raw queue: what a stream's end puts in it.
        runner.Test("quic: a client's reset is reported unless the stream had arrived whole", () =>
        {
            var seen = new List<string>();
            using CreditProbeClient client = Connect(async conn =>
            {
                while (true)
                {
                    QuicRecvSnapshot snap = await conn.ReadAsync();
                    while (conn.TryGetDelivery(in snap, out QuicRecvRing.Delivery item))
                    {
                        lock (seen)
                        {
                            seen.Add($"{item.StreamId} {item.Kind}{(item.Fin ? "+fin" : "")}");
                        }
                        if (item is { Kind: QuicStreamEvent.Data, Fin: false })
                        {
                            conn.SendStream(item.StreamId, "a"u8, fin: item.StreamId == 8);   // on 4 with what 0 left in the pool
                        }
                        else if (item.StreamId != 8 && item.Kind != QuicStreamEvent.Closed)
                        {
                            await new RingTimer(conn.Reactor).DelayAsync(50);   // by then both resets are in
                            conn.SendStream(item.StreamId, "a"u8, fin: true);
                        }
                        conn.ReturnBuffer(in item);
                    }
                    if (snap.IsClosed)
                    {
                        return;
                    }
                    conn.ResetRead();
                }
            }, "echo");

            foreach (long stream in new long[] { 0, 4, 8 })   // whole, cut short, and cut short behind its answer
            {
                Assert.Equal(stream, Open(client));
                Assert.True(client.TrySendAll(stream, "q"u8.ToArray(), timeoutMs: 10_000, fin: stream == 0), $"stream {stream} took nothing");
                if (stream == 8)
                {
                    AssertEnded(client, stream, atLeast: 1);
                }
                client.Reset(stream);
                AssertEnded(client, stream, atLeast: 1);
                PumpUntil(client, () => { lock (seen) return seen.Contains($"{stream} Closed"); }, $"stream {stream} did not close");
            }
            Assert.Equal("0 Data+fin, 0 Closed, 4 Data, 4 Reset, 4 Closed, 8 Data, 8 Reset, 8 Closed", string.Join(", ", seen));
        });

        runner.Test("quic: 100 streams of each direction can end in one packet, those the server reset with the client's own", () =>
        {
            Reactor? reactor = null;
            QuicConnection? served = null;
            var requests = new HashSet<long>();
            using CreditProbeClient client = Connect(async conn =>
            {
                Volatile.Write(ref served, conn);
                Volatile.Write(ref reactor, conn.Reactor);
                while (true)
                {
                    QuicRecvSnapshot snap = await conn.ReadAsync();
                    while (conn.TryGetDelivery(in snap, out QuicRecvRing.Delivery item))
                    {
                        if (item is { Kind: QuicStreamEvent.Data, Fin: true })
                        {
                            conn.SendStream(item.StreamId, "a"u8, fin: true);
                        }
                        else if (item.Kind == QuicStreamEvent.Data)
                        {
                            lock (requests) requests.Add(item.StreamId);
                        }
                        conn.ReturnBuffer(in item);
                    }
                    if (snap.IsClosed)
                    {
                        return;
                    }
                    conn.ResetRead();
                }
            }, "echo");

            var unis = new List<long>();
            for (int i = 0; i < 100; i++)
            {
                unis.Add(client.TryOpenUni());
                Assert.True(client.TrySendAll(Open(client), "q"u8.ToArray(), timeoutMs: 10_000, fin: false)
                    && client.TrySendAll(unis[i], "u"u8.ToArray(), timeoutMs: 10_000, fin: false), $"stream {i + 1} of either direction was not taken");
            }
            PumpUntil(client, () => { lock (requests) return requests.Count == 200; }, "the server did not get them all");
            unis.ForEach(client.Reset);
            AssertEndTogether(client, reactor!, () =>
            {
                foreach (long stream in requests.Where(static id => (id & 2) == 0))
                {
                    served!.ResetStream(stream, 0x102);
                }
            });

            long next = Open(client);
            Assert.True(client.TrySendAll(next, "q"u8.ToArray(), timeoutMs: 10_000), "a new stream took nothing");
            AssertEnded(client, next, atLeast: 1);
        });
    }

    // Outside an engine cycle, as what a timer or a database resumes is, so nothing reads the connection's queue. The client
    // looks once all of it is in, and answers in a packet.
    private static void AssertEndTogether(CreditProbeClient client, Reactor reactor, Action end)
    {
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        reactor.ScheduleOnReactor(_ =>
        {
            end();
            ended.SetResult();
        }, null);
        Assert.True(ended.Task.Wait(10_000), "the reactor did not get to it");
        Thread.Sleep(3);
        for (int i = 0; i < 20; i++)
        {
            client.Pump(waitMs: 5);
        }
    }

    private static Task Serve(QuicConnection quic, string stack, bool reader, bool writer, Action handled)
    {
        async ValueTask<int> Read<T>(Func<ValueTask<T>> readAsync, Func<T, int> length)
        {
            handled();
            try
            {
                while (reader && length(await readAsync()) > 0)
                {
                }
                return 200;
            }
            catch (IOException)
            {
                return 400;   // cut short
            }
        }

        if (stack == "http3")
        {
            var http3 = new Http3Connection(quic);
            async ValueTask Write(ValueTask<int> status, Http3ResponseWriter to) => to.WriteHeaders(new Http3Response { Status = await status });
            async ValueTask<Http3Response> Whole(ValueTask<int> status) => new() { Status = await status, Body = "ok"u8.ToArray() };
            return (reader, writer) switch
            {
                (false, false) => http3.RunAsync((Http3Request _) => Whole(Read(static () => default(ValueTask<int>), static n => n))),
                (false, true)  => http3.RunAsync((Http3Request _, Http3ResponseWriter to) => Write(Read(static () => default(ValueTask<int>), static n => n), to)),
                (true, false)  => http3.RunAsync((Http3Request _, Http3BodyReader body) => Whole(Read(() => body.ReadAsync(), static b => b.Length))),
                _              => http3.RunAsync((Http3Request _, Http3BodyReader body, Http3ResponseWriter to) => Write(Read(() => body.ReadAsync(), static b => b.Length), to)),
            };
        }

        var nghttp3 = new Nghttp3Connection(quic);
        async ValueTask WriteNative(ValueTask<int> status, Nghttp3ResponseWriter to) => to.WriteHeaders(new Nghttp3Response { Status = await status });
        async ValueTask<Nghttp3Response> WholeNative(ValueTask<int> status) => new() { Status = await status, Body = "ok"u8.ToArray() };
        return (reader, writer) switch
        {
            (false, false) => nghttp3.RunAsync((Nghttp3Request _) => WholeNative(Read(static () => default(ValueTask<int>), static n => n))),
            (false, true)  => nghttp3.RunAsync((Nghttp3Request _, Nghttp3ResponseWriter to) => WriteNative(Read(static () => default(ValueTask<int>), static n => n), to)),
            (true, false)  => nghttp3.RunAsync((Nghttp3Request _, Nghttp3BodyReader body) => WholeNative(Read(() => body.ReadAsync(), static b => b.Length))),
            _              => nghttp3.RunAsync((Nghttp3Request _, Nghttp3BodyReader body, Nghttp3ResponseWriter to) => WriteNative(Read(() => body.ReadAsync(), static b => b.Length), to)),
        };
    }

    // A handler that takes its request and answers with size bytes, after delayMs unless that is 0.
    private static Task Answering(QuicConnection conn, string stack, bool reader, int delayMs, int size)
    {
        async ValueTask<byte[]> Body()
        {
            if (delayMs > 0)
            {
                await new RingTimer(conn.Reactor).DelayAsync(delayMs);
            }
            return new byte[size];
        }

        return (stack, reader) switch
        {
            ("http3", false) => new Http3Connection(conn).RunAsync(async (Http3Request _) => new Http3Response { Status = 200, Body = await Body() }),
            ("http3", true)  => new Http3Connection(conn).RunAsync(async (Http3Request _, Http3BodyReader _) => new Http3Response { Status = 200, Body = await Body() }),
            (_, false)       => new Nghttp3Connection(conn).RunAsync(async (Nghttp3Request _) => new Nghttp3Response { Status = 200, Body = await Body() }),
            _                => new Nghttp3Connection(conn).RunAsync(async (Nghttp3Request _, Nghttp3BodyReader _) => new Nghttp3Response { Status = 200, Body = await Body() }),
        };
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

    private static void Reset(RecordingQuic quic, long stream)
    {
        Assert.True(quic.EnqueueStreamEvent(stream, QuicStreamEvent.Reset, H3RequestCancelled), "the recv ring rejected the item");
        quic.SignalDataArrived();
    }

    private static long Open(CreditProbeClient client)
    {
        long stream = -1;
        PumpUntil(client, () => (stream = client.TryOpenBidi()) >= 0, "no stream could be opened: the ones that were never closed");
        return stream;
    }

    private static void AssertAnswered(CreditProbeClient client, int atLeast)
    {
        long stream = Open(client);
        Assert.True(client.TrySendAll(stream, Headers(Get), timeoutMs: 10_000), "a new stream took nothing");
        AssertEnded(client, stream, atLeast);
    }

    private static void AssertEnded(CreditProbeClient client, long stream, int atLeast)
    {
        long bytes = 0;
        bool fin = false;
        PumpUntil(client, () => (client.TryGetEcho(stream, out bytes, out _, out fin) && fin) || client.Resets.ContainsKey(stream), $"stream {stream} was not answered");
        Assert.True(fin && bytes >= atLeast, $"stream {stream}: {bytes} bytes of its answer, {(fin ? "and its end" : $"and a reset with 0x{client.Resets.GetValueOrDefault(stream):x}")}");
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
}
