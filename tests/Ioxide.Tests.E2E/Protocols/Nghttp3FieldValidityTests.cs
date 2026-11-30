using System.Text;
using ioxide;
using ioxide.nghttp3;
using ioxide.ngtcp2;
using static Ioxide.Tests.H3ErrorCodeTests;

namespace Ioxide.Tests;

/// <summary>
/// RFC 9114 4.1.2, 4.2, 4.3.1 and 10.3 on ioxide.nghttp3: a malformed request is a stream error of type
/// H3_MESSAGE_ERROR. It is never processed, and the other requests on its connection are. nghttp3
/// refuses these requests itself, and reports each as an error of the whole connection; what is
/// pinned here is that only the request's own stream pays for it.
/// </summary>
/// <remarks>
/// Most are driven through <see cref="H3ErrorCodeTests"/>'s recording transport, so every test pins
/// what reached the handler. Each rig feeds stream 0 the request under test and stream 4 a well-formed
/// GET, so a refusal that gave up on the whole connection is caught as surely as a request that was
/// served. Some run over real QUIC, where the cost shows: the next request on the connection.
///
/// The connection serves on because of what nghttp3 does after it reports a malformed request, which
/// its API leaves undefined: these tests are what fails if a bump of the pinned nghttp3 changes it.
/// </remarks>
internal static class Nghttp3FieldValidityTests
{
    private const ulong H3MessageError = 0x010e;

    // :method GET (17), :scheme https (23) and :path / (1) from the static table, and :authority
    // "localhost" as a literal on its static name (0): nghttp3 refuses a request with no authority.
    private static readonly byte[] Get = [0xD1, 0xD7, 0xC1, 0x50, 0x09, .. "localhost"u8];

    private static readonly byte[] Authority = [0x50, 0x09, .. "localhost"u8];

    public static void Register(Runner runner)
    {
        RegisterRefused(runner);
        RegisterBodyReader(runner);
        RegisterDynamicTable(runner);
        RegisterOverQuic(runner);
        RegisterValueCharacters(runner);
        RegisterControls(runner);
    }

    // --- what RFC 9114 makes malformed: reset, never handled, and the connection serves on ---------

    private static void RegisterRefused(Runner runner)
    {
        byte[] post = Headers([.. Get, .. Literal("content-length", "3")]);

        foreach ((string name, byte[] bytes) in new[]
        {
            ("an uppercase field name", Headers([.. Get, .. Literal("X-Trace", "1")])),
            ("a connection field", Headers([.. Get, .. Literal("connection", "keep-alive")])),
            ("a keep-alive field", Headers([.. Get, .. Literal("keep-alive", "timeout=5")])),
            ("a proxy-connection field", Headers([.. Get, .. Literal("proxy-connection", "keep-alive")])),
            ("a transfer-encoding field", Headers([.. Get, .. Literal("transfer-encoding", "chunked")])),
            ("an upgrade field", Headers([.. Get, .. Literal("upgrade", "websocket")])),
            ("a te other than trailers", Headers([.. Get, .. Literal("te", "gzip")])),
            ("no :method", Headers([0xD7, 0xC1, .. Authority])),
            ("no :scheme", Headers([0xD1, 0xC1, .. Authority])),
            ("no :path", Headers([0xD1, 0xD7, .. Authority])),
            ("an empty :path", Headers([0xD1, 0xD7, 0x51, 0x00, .. Authority])),
            ("neither :authority nor host", Headers([0xD1, 0xD7, 0xC1])),

            // 4.1.2: content-length must equal the sum of the DATA frames.
            ("a body that runs past its content-length", [.. post, .. Data("hello"u8)]),
            ("a body that ends short of its content-length", [.. post, .. Data("h"u8)]),

            // 4.3: pseudo-header fields must not appear in a trailer section.
            ("a pseudo-header in its trailers", [.. Headers(Get), .. Data("abc"u8), .. Headers([0x51, 0x02, .. "/x"u8])]),

            // No field section at all: refused before nghttp3 tells ioxide of any request on the stream.
            ("an empty HEADERS frame", [0x01, 0x00]),
        })
        {
            string shape = name;
            byte[] stream = bytes;

            runner.Test($"nghttp3: a request with {shape} is reset with H3_MESSAGE_ERROR and never handled, and the connection serves on", () =>
                AssertRefused(Serve(stream)));
        }

        runner.Test("nghttp3: a malformed request whose fields arrive in two reads is reset, and the rest of it is never parsed", () =>
        {
            // nghttp3 stops part way through the field section without counting what it read of it.
            // Read on from there, the second half and its fin end the stream inside a frame nghttp3
            // still counts as unread: H3_FRAME_ERROR, and the whole connection goes.
            byte[] last = Literal("x-b", "2");
            byte[] frame = Headers([.. Get, .. Literal("X-Trace", "1"), .. last]);
            AssertRefused(Serve(frame[..^last.Length], frame[^last.Length..]));
        });
    }

    private static void AssertRefused(Outcome outcome)
    {
        Assert.True(outcome.Fault is null, $"the run loop faulted: {outcome.Fault}");
        Assert.True(outcome.Completed, "the run loop should complete inline once the transport closes");
        Assert.True(!outcome.Handed.Any(h => h.StartsWith("0 ", StringComparison.Ordinal)),
            $"the handler was handed stream 0: [{string.Join(" | ", outcome.Handed)}]");
        Assert.True(outcome.Resets.SequenceEqual([(0L, H3MessageError)]),
            $"expected stream 0 reset with H3_MESSAGE_ERROR and nothing else, got [{Describe(outcome.Resets)}]");
        Assert.True(outcome.Handed.Count == 1 && outcome.Handed[0].StartsWith("4 ", StringComparison.Ordinal),
            $"the well-formed request on stream 4 was not served alone: [{string.Join(" | ", outcome.Handed)}]");
        Assert.True(outcome.ClosedWith is null, $"one malformed request closed the connection with 0x{outcome.ClosedWith:x}");
    }

    // --- a handler that takes a body reader: dispatched at the end of the headers --------------------

    private static void RegisterBodyReader(Runner runner)
    {
        byte[] headers = Headers([.. Get, .. Literal("content-length", "3")]);
        byte[] overrun = Data("hello"u8);

        runner.Test("nghttp3: a body past its content-length in the read that ended its headers is reset before the handler taking a body reader is handed it", () =>
        {
            // The request was made ready at its headers, a few bytes before nghttp3 refused its body.
            var quic = new RecordingQuic();
            byte[] stream = [.. headers, .. overrun];
            Feed(quic, stream);

            var handed = new List<long>();
            Task run = new Nghttp3Connection(quic).RunAsync(async (Nghttp3Request request, Nghttp3BodyReader body) =>
            {
                handed.Add(request.StreamId);
                while (!(await body.ReadAsync()).IsEmpty)
                {
                }
                return Nghttp3Response.Text("ok");
            });

            Assert.True(run.IsCompleted && run.Exception is null, $"the run loop did not end cleanly: {run.Exception?.GetBaseException()}");
            Assert.True(handed.SequenceEqual([4L]), $"expected stream 4 alone to reach the handler, got [{string.Join(", ", handed)}]");
            AssertResetAlone(quic);
        });

        runner.Test("nghttp3: a body that runs past its content-length while its handler reads it is reset with H3_MESSAGE_ERROR, and the read raises", () =>
        {
            ReadingRefused outcome = RefuseWhileReading(headers, overrun);

            Assert.Equal("raised IOException", outcome.Read);
            Assert.True(outcome.Run.IsCompleted && outcome.Run.Exception is null,
                $"the run loop did not end cleanly: {outcome.Run.Exception?.GetBaseException()}");
            Assert.True(outcome.Handed.SequenceEqual([0L, 4L]), $"expected streams 0 and 4 to reach the handler, got [{string.Join(", ", outcome.Handed)}]");
            AssertResetAlone(outcome.Quic);
        });

        runner.Test("nghttp3: the answer a handler gives once its read raised on a refused request is never queued", () =>
        {
            // nghttp3 schedules a response submitted for a stream whose write side it was told to shut,
            // so an answer that got that far would be framed and handed to the transport for a stream
            // already reset.
            ReadingRefused outcome = RefuseWhileReading(headers, overrun);

            Assert.Equal("raised IOException", outcome.Read);
            Assert.True(!outcome.Quic.Sent.Any(s => s.StreamId == 0),
                $"{outcome.Quic.Sent.Count(s => s.StreamId == 0)} answer write(s) for stream 0 reached the transport after its reset");
            Assert.True(outcome.Quic.StopReadings.Count == 0,
                $"the answer's STOP_SENDING went out for a stream already reset: [{Describe(outcome.Quic.StopReadings)}]");
            Assert.True(outcome.Quic.Sent.Any(s => s.StreamId == 4 && s.Fin), "stream 4 was never answered");
        });

        runner.Test("nghttp3: a streamed handler that throws before its headers once its request was refused has no 500 sent for it", () =>
        {
            // A streamed handler that fails before writing its headers is answered 500 for it - unless its
            // stream was reset, where the 500 would go the way of any other late answer.
            var quic = new RecordingQuic();
            Assert.True(quic.EnqueueStreamData(0, headers, false), "the recv ring rejected the item");

            var faults = new List<string>();
            Task run = new Nghttp3Connection(quic, new Nghttp3Options { OnHandlerFault = (_, e) => faults.Add(e.GetType().Name) }).RunAsync(
                async (Nghttp3Request request, Nghttp3BodyReader body, Nghttp3ResponseWriter writer) =>
                {
                    if (request.StreamId == 0)
                    {
                        while (!(await body.ReadAsync()).IsEmpty)   // raises once the request is refused, and is let go
                        {
                        }
                    }
                    writer.WriteHeaders(new Nghttp3Response { Status = 200 });
                });
            Assert.True(!run.IsCompleted, "the run loop ended before stream 0's body arrived");

            Assert.True(quic.EnqueueStreamData(0, overrun, false), "the recv ring rejected the item");
            quic.SignalDataArrived();
            Assert.True(quic.EnqueueStreamData(4, Headers(Get), true), "the recv ring rejected the item");
            quic.MarkClosed();

            Assert.True(run.IsCompleted && run.Exception is null, $"the run loop did not end cleanly: {run.Exception?.GetBaseException()}");
            Assert.True(faults.SequenceEqual(["IOException"]), $"expected the handler's IOException alone to reach the hook, got [{string.Join(", ", faults)}]");
            Assert.True(!quic.Sent.Any(s => s.StreamId == 0), "a 500 for stream 0 reached the transport after its reset");
            Assert.True(quic.Sent.Any(s => s.StreamId == 4 && s.Fin), "stream 4 was never answered");
            AssertResetAlone(quic);
        });

        runner.Test("nghttp3: every byte a reset upload delivered is credited back, so the connection window keeps its size", () =>
        {
            // While a handler reads the body the stream is paced: nothing but the h3 layer credits its
            // bytes. Here the refused DATA frame, and the one after it that nghttp3 takes as read.
            ReadingRefused outcome = RefuseWhileReading(headers, overrun);

            Assert.True(outcome.Credited >= outcome.Delivered,
                $"stream 0 delivered {outcome.Delivered} bytes after its headers and {outcome.Credited} were credited: "
                + "the rest is gone from the connection's window for good");
        });

        runner.Test("nghttp3: a streamed response whose request runs past its content-length finds its stream gone on its next flush", () =>
        {
            // The reset ends the response as a STOP_SENDING would. A writer nobody told keeps handing
            // chunks over, each flush returns at once and not completed, and a handler that writes
            // until it is told to stop never is.
            var quic = new RecordingQuic();
            Assert.True(quic.EnqueueStreamData(0, headers, false), "the recv ring rejected the item");

            string outcome = "never got past its body";
            Task run = new Nghttp3Connection(quic).RunAsync(
                async (Nghttp3Request request, Nghttp3BodyReader body, Nghttp3ResponseWriter writer) =>
                {
                    writer.WriteHeaders(new Nghttp3Response { Status = 200 });
                    if (request.StreamId != 0)
                    {
                        return;
                    }
                    await writer.FlushAsync();

                    string read;
                    try
                    {
                        while (!(await body.ReadAsync()).IsEmpty)
                        {
                        }
                        read = "ended";
                    }
                    catch (IOException)
                    {
                        read = "raised";
                    }

                    "after"u8.CopyTo(writer.GetSpan(5));
                    writer.Advance(5);
                    bool gone = (await writer.FlushAsync()).IsCompleted;
                    outcome = $"body {read}, flush {(gone ? "completed" : "not completed")}";
                });
            Assert.True(!run.IsCompleted, "the run loop ended before stream 0's body arrived");

            Assert.True(quic.EnqueueStreamData(0, overrun, true), "the recv ring rejected the item");
            quic.SignalDataArrived();
            Assert.True(quic.EnqueueStreamData(4, Headers(Get), true), "the recv ring rejected the item");
            quic.MarkClosed();

            Assert.Equal("body raised, flush completed", outcome);
            Assert.True(run.IsCompleted && run.Exception is null, $"the run loop did not end cleanly: {run.Exception?.GetBaseException()}");
            Assert.True(quic.Sent.Any(s => s.StreamId == 4 && s.Fin), "stream 4 was never answered");
            AssertResetAlone(quic);
        });

        runner.Test("nghttp3: a streamed chunk still queued in nghttp3 when its request is refused never reaches the transport", () =>
        {
            // The transport at its send high-water stops the pump part way through the chunk, and nghttp3
            // keeps the rest. Once the high-water drains, a stream nghttp3 still had scheduled would get
            // the rest of it, and a fin, after its reset.
            const int Chunk = 40_000;
            var quic = new RecordingQuic { SendHighWater = 4096 };
            Assert.True(quic.EnqueueStreamData(0, headers, false), "the recv ring rejected the item");

            string outcome = "never got past its body";
            Task run = new Nghttp3Connection(quic).RunAsync(
                async (Nghttp3Request request, Nghttp3BodyReader body, Nghttp3ResponseWriter writer) =>
                {
                    writer.WriteHeaders(new Nghttp3Response { Status = 200 });
                    if (request.StreamId != 0)
                    {
                        return;
                    }
                    writer.GetSpan(Chunk)[..Chunk].Fill((byte)'x');
                    writer.Advance(Chunk);
                    await writer.FlushAsync();

                    try
                    {
                        while (!(await body.ReadAsync()).IsEmpty)
                        {
                        }
                        outcome = "body ended";
                    }
                    catch (IOException)
                    {
                        outcome = "body raised";
                    }
                });
            long before = SentOn(quic, 0);
            Assert.True(before > 0 && before < Chunk, $"expected part of the chunk sent and the rest queued in nghttp3, {before} bytes went out");

            Assert.True(quic.EnqueueStreamData(0, overrun, false), "the recv ring rejected the item");
            quic.SignalDataArrived();
            Assert.Equal("body raised", outcome);

            quic.SendHighWater = long.MaxValue;
            quic.OnSendCapacityAvailable?.Invoke();
            Assert.True(SentOn(quic, 0) == before, $"stream 0 got {SentOn(quic, 0) - before} more bytes once the high-water drained, after its reset");

            // The transport reports the stream gone, as the real one does after a reset, and the writer
            // and the request go back to their pools for the next request.
            Assert.True(quic.EnqueueStreamEvent(0, QuicStreamEvent.StopSending, H3MessageError), "the recv ring rejected the item");
            Assert.True(quic.EnqueueStreamEvent(0, QuicStreamEvent.Closed, H3MessageError), "the recv ring rejected the item");
            Assert.True(quic.EnqueueStreamData(4, Headers(Get), true), "the recv ring rejected the item");
            quic.MarkClosed();

            Assert.True(run.IsCompleted && run.Exception is null, $"the run loop did not end cleanly: {run.Exception?.GetBaseException()}");
            Assert.True(quic.Sent.Any(s => s.StreamId == 4 && s.Fin), "stream 4 was never answered");
            AssertResetAlone(quic);
        });

        runner.Test("nghttp3: once the transport reports a refused stream gone, its request goes back to the pool and the next request it carries is answered", () =>
        {
            // The real transport reports a stream it reset as gone (StopSending, then Closed); the recording
            // one leaves that to the test. The refused request returns to the pool, and stream 4 takes it
            // and answers after an await, where a refused request's answer is held back: it must not
            // inherit the refusal.
            var quic = new RecordingQuic();
            Assert.True(quic.EnqueueStreamData(0, headers, false), "the recv ring rejected the item");

            var handed = new List<long>();
            Task run = new Nghttp3Connection(quic).RunAsync(async (Nghttp3Request request, Nghttp3BodyReader body) =>
            {
                handed.Add(request.StreamId);
                try
                {
                    while (!(await body.ReadAsync()).IsEmpty)
                    {
                    }
                }
                catch (IOException)
                {
                }
                return Nghttp3Response.Text($"ok {request.StreamId}");
            });

            Assert.True(quic.EnqueueStreamData(0, overrun, false), "the recv ring rejected the item");
            quic.SignalDataArrived();

            Assert.True(quic.EnqueueStreamEvent(0, QuicStreamEvent.StopSending, H3MessageError), "the recv ring rejected the item");
            Assert.True(quic.EnqueueStreamEvent(0, QuicStreamEvent.Closed, H3MessageError), "the recv ring rejected the item");
            Assert.True(quic.EnqueueStreamData(4, Headers([.. Get, .. Literal("content-length", "2")]), false), "the recv ring rejected the item");
            quic.SignalDataArrived();
            Assert.True(quic.EnqueueStreamData(4, Data("ab"u8), true), "the recv ring rejected the item");
            quic.MarkClosed();

            Assert.True(run.IsCompleted && run.Exception is null, $"the run loop did not end cleanly: {run.Exception?.GetBaseException()}");
            Assert.True(handed.SequenceEqual([0L, 4L]), $"expected streams 0 and 4 to reach the handler, got [{string.Join(", ", handed)}]");
            Assert.True(quic.Sent.Any(s => s.StreamId == 4 && s.Fin), "stream 4, carried by the refused request's pooled object, was never answered");
            Assert.True(!quic.Sent.Any(s => s.StreamId == 0), "stream 0 was answered after its reset");
            AssertResetAlone(quic);
        });
    }

    private sealed record ReadingRefused(RecordingQuic Quic, Task Run, List<long> Handed, string Read, long Delivered, long Credited);

    // Stream 0's headers alone, so its handler is reading the body when the next pass brings the refused
    // DATA frame, then one more frame for the stream; stream 4 comes in a third pass. The handler answers
    // whatever its read did.
    private static ReadingRefused RefuseWhileReading(byte[] headers, byte[] refused)
    {
        var quic = new RecordingQuic();
        Assert.True(quic.EnqueueStreamData(0, headers, false), "the recv ring rejected the item");

        var handed = new List<long>();
        string read = "still reading";
        Task run = new Nghttp3Connection(quic).RunAsync(async (Nghttp3Request request, Nghttp3BodyReader body) =>
        {
            handed.Add(request.StreamId);
            try
            {
                while (!(await body.ReadAsync()).IsEmpty)
                {
                }
                if (request.StreamId == 0)
                {
                    read = "ended";
                }
            }
            catch (IOException e) when (request.StreamId == 0)
            {
                read = $"raised {e.GetType().Name}";
            }
            return Nghttp3Response.Text("ok");
        });
        Assert.True(!run.IsCompleted && handed.SequenceEqual([0L]), "the handler was not reading stream 0's body when its DATA arrived");

        byte[] after = Data("abc"u8);
        int creditsBefore = quic.Credits.Count;
        Assert.True(quic.EnqueueStreamData(0, refused, false), "the recv ring rejected the item");
        Assert.True(quic.EnqueueStreamData(0, after, true), "the recv ring rejected the item");
        quic.SignalDataArrived();

        // Taken now: the connection's close would cut the body off too, and its reader would raise then.
        string readAtReset = read;
        long credited = quic.Credits.Skip(creditsBefore).Where(c => c.StreamId == 0).Sum(c => c.Bytes);

        Assert.True(quic.EnqueueStreamData(4, Headers(Get), true), "the recv ring rejected the item");
        quic.MarkClosed();

        return new ReadingRefused(quic, run, handed, readAtReset, refused.Length + after.Length, credited);
    }

    // The stream error, and no connection error.
    private static void AssertResetAlone(RecordingQuic quic)
    {
        Assert.True(quic.Resets.SequenceEqual([(0L, H3MessageError)]),
            $"expected stream 0 reset with H3_MESSAGE_ERROR and nothing else, got [{Describe(quic.Resets)}]");
        Assert.True(quic.ClosedWith is null, $"one malformed request closed the connection with 0x{quic.ClosedWith:x}");
    }

    private static long SentOn(RecordingQuic quic, long streamId) => quic.Sent.Where(s => s.StreamId == streamId).Sum(s => (long)s.Bytes.Length);

    // --- with the QPACK dynamic table on: the decoder's state after a refusal ------------------------

    private static void RegisterDynamicTable(Runner runner)
    {
        // The peer's encoder stream: its type, Set Dynamic Table Capacity 4096, and x-dyn: v1 inserted
        // with a literal name (entry 0). A section that refers to entry 0 starts with Required Insert
        // Count 1, encoded as 2 against a 4096-byte table, and Base 1: 02 00. 0x80 is entry 0 by
        // relative index. Stream 11 is ioxide's decoder stream, the third the recording transport opens.
        byte[] encoder = [0x02, .. PrefixInt(0x20, 5, 4096), 0x45, .. "x-dyn"u8, 0x02, .. "v1"u8];
        byte[] referring = HeadersWith([0x02, 0x00], [.. Get, 0x80]);

        runner.Test("nghttp3 (dynamic table): a field refused part way through a section that refers to the table cancels the stream, unacknowledged, and the next section's reference decodes", () =>
        {
            // On the decoder stream: its type (03), then Stream Cancellation for stream 0 (40), and stream
            // 4's Section Acknowledgment (84). No acknowledgment for stream 0's abandoned section.
            Outcome outcome = ServeItems(DynamicTable,
                (2, encoder, false),
                (0, HeadersWith([0x02, 0x00], [.. Get, 0x80, .. Literal("X-Trace", "1"), .. Literal("x-b", "2")]), true),
                (4, referring, true));

            AssertRefusedWithTable(outcome, "4 GET / x-dyn=v1");
            AssertDecoderStream(outcome.Quic, [0x03, 0x40, 0x84]);
        });

        runner.Test("nghttp3 (dynamic table): a request refused once its section ended is cancelled after the decoder acknowledged it, and the next section's reference decodes", () =>
        {
            // No :path: the check that fails comes after the section ended, so nghttp3 has acknowledged it
            // (80) before the refusal cancels the stream (40). RFC 9204 4.4.2 allows the order, and an
            // encoder holds nothing for a stream whose sections were all acknowledged.
            Outcome outcome = ServeItems(DynamicTable,
                (2, encoder, false),
                (0, HeadersWith([0x02, 0x00], [0xD1, 0xD7, .. Authority, 0x80]), true),
                (4, referring, true));

            AssertRefusedWithTable(outcome, "4 GET / x-dyn=v1");
            AssertDecoderStream(outcome.Quic, [0x03, 0x80, 0x40, 0x84]);
        });

        runner.Test("nghttp3 (dynamic table): a refused field that is a table entry leaves the table whole for the sections after it", () =>
        {
            // Entry 0 is connection: keep-alive and entry 1 x-dyn: v1; stream 0 refers to entry 0 and is
            // refused. The encoder then duplicates entry 1 (00: relative index 0, entry 2), and stream 4
            // (Required Insert Count 3, encoded 4, Base 3) refers to entry 2 (80) and entry 1 (81).
            byte[] entries = [0x02, .. PrefixInt(0x20, 5, 4096), 0x4A, .. "connection"u8, 0x0A, .. "keep-alive"u8, 0x45, .. "x-dyn"u8, 0x02, .. "v1"u8];
            Outcome outcome = ServeItems(DynamicTable,
                (2, entries, false),
                (0, referring, true),
                (2, [0x00], false),
                (4, HeadersWith([0x04, 0x00], [.. Get, 0x80, 0x81]), true));

            AssertRefusedWithTable(outcome, "4 GET / x-dyn=v1 x-dyn=v1");
        });
    }

    private static readonly Nghttp3Options DynamicTable = new() { QpackDynamicTableCapacity = 4096, QpackBlockedStreams = 16 };

    private static void AssertRefusedWithTable(Outcome outcome, string served)
    {
        Assert.True(outcome.Fault is null && outcome.Completed, $"the run loop did not end cleanly: {outcome.Fault}");
        Assert.True(outcome.Resets.SequenceEqual([(0L, H3MessageError)]),
            $"expected stream 0 reset with H3_MESSAGE_ERROR and nothing else, got [{Describe(outcome.Resets)}]");
        Assert.True(outcome.Handed.SequenceEqual([served]), $"expected [{served}] alone to reach the handler, got [{string.Join(" | ", outcome.Handed)}]");
        Assert.True(outcome.ClosedWith is null, $"one malformed request closed the connection with 0x{outcome.ClosedWith:x}");
    }

    private static void AssertDecoderStream(RecordingQuic quic, byte[] expected)
    {
        byte[] decoder = [.. quic.Sent.Where(s => s.StreamId == 11).SelectMany(s => s.Bytes)];
        Assert.True(decoder.SequenceEqual(expected),
            $"the decoder stream carried {Convert.ToHexString(decoder)}, expected {Convert.ToHexString(expected)}");
    }

    // --- over real QUIC: the reset on the wire, and the request after it ----------------------------

    private static void RegisterOverQuic(Runner runner)
    {
        runner.Test("nghttp3 (over QUIC): a request carrying connection: keep-alive is refused, and the next request on the connection is served", () =>
        {
            using H3TestClient client = ServeOverQuic(bodyReader: false, out Func<int> served);
            Assert.True(client.Get("/first", timeoutMs: 5000).Status == 200, "the control GET was not answered: the rig serves nothing");

            (int status, _) = client.Request("GET", "/bad", null, [("connection", "keep-alive")], timeoutMs: 5000);
            AssertResetOnTheWire(client, status, "the request carrying connection: keep-alive");
            Assert.True(served() == 1, $"the request carrying connection: keep-alive reached a handler: {served()} served");

            (int after, _) = client.Get("/after", timeoutMs: 5000);
            Assert.True(after == 200 && !client.PeerClosed,
                $"the request after it got {after}" + (client.PeerClosed ? ": the server closed the connection" : ""));
        });

        runner.Test("nghttp3 (over QUIC): an upload short of its content-length is refused, and the next request on the connection is served", () =>
        {
            using H3TestClient client = ServeOverQuic(bodyReader: true, out Func<int> served);
            Assert.True(client.Get("/first", timeoutMs: 5000).Status == 200, "the control GET was not answered: the rig serves nothing");

            (int status, _) = client.Request("POST", "/short", "0123456789"u8.ToArray(), [("content-length", "100")], timeoutMs: 5000);
            AssertResetOnTheWire(client, status, "ten body bytes under content-length: 100");
            Assert.True(served() == 1, $"ten body bytes under content-length: 100 were read whole: {served()} served");

            (int after, _) = client.Get("/after", timeoutMs: 5000);
            Assert.True(after == 200 && !client.PeerClosed,
                $"the request after it got {after}" + (client.PeerClosed ? ": the server closed the connection" : ""));
        });

        // Past the 256 KiB stream window, so the handler is dispatched at the headers and reading by the
        // time the body turns out malformed: past its content-length (refused at the DATA that crosses
        // it) or short of it (refused at the fin).
        foreach ((string name, long contentLength) in new[] { ("past", 300_000L), ("short of", 2_000_000L) })
        {
            string shape = name;
            long declared = contentLength;

            runner.Test($"nghttp3 (over QUIC): a 600 KB upload {shape} its content-length is refused while its handler reads it, and the next request on the connection is served", () =>
            {
                var counts = new UploadCounts();
                using H3TestClient client = ServeUploadsOverQuic(counts);
                Assert.True(client.Get("/first", timeoutMs: 5000).Status == 200, "the control GET was not answered: the rig serves nothing");

                (int status, _) = client.Request("POST", "/big", new byte[600_000], [("content-length", declared.ToString())], timeoutMs: 10_000);
                AssertResetOnTheWire(client, status, "the upload");
                Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref counts.Raised) == 1, 5000),
                    $"the handler's read never raised (read {Volatile.Read(ref counts.Read)} bytes, whole bodies {Volatile.Read(ref counts.Whole)}): it was not reading when the upload was refused");

                (int after, _) = client.Get("/after", timeoutMs: 5000);
                Assert.True(after == 200 && !client.PeerClosed,
                    $"the request after it got {after}" + (client.PeerClosed ? ": the server closed the connection" : ""));
            });
        }

        runner.Test("nghttp3 (over QUIC, dynamic table): a real encoder's te: gzip and short upload are refused, and the requests after each are served", () =>
        {
            // The client's nghttp3 encoder inserts te and user-agent into the table once the server's
            // SETTINGS allow one, and refers to them in later sections.
            using H3TestClient client = ServeOverQuic(bodyReader: false, out Func<int> served,
                new Nghttp3Options { QpackDynamicTableCapacity = 4096, QpackBlockedStreams = 100 });
            Assert.True(client.Get("/first", timeoutMs: 5000).Status == 200, "the control GET was not answered: the rig serves nothing");

            (int bad, _) = client.Request("GET", "/bad", null, [("te", "gzip"), ("user-agent", "probe/1")], timeoutMs: 5000);
            AssertResetOnTheWire(client, bad, "te: gzip");
            (int after, _) = client.Request("GET", "/after", null, [("user-agent", "probe/1")], timeoutMs: 5000);
            Assert.True(after == 200 && !client.PeerClosed, $"the request after te: gzip got {after}" + (client.PeerClosed ? ": the server closed the connection" : ""));

            (int shortUpload, _) = client.Request("POST", "/short", "0123456789"u8.ToArray(), [("content-length", "100"), ("user-agent", "probe/1")], timeoutMs: 5000);
            AssertResetOnTheWire(client, shortUpload, "ten body bytes under content-length: 100");
            (int after2, _) = client.Request("GET", "/after2", null, [("user-agent", "probe/1"), ("te", "trailers")], timeoutMs: 5000);
            Assert.True(after2 == 200 && !client.PeerClosed, $"the request after the short upload got {after2}" + (client.PeerClosed ? ": the server closed the connection" : ""));
            Assert.True(served() == 3, $"expected /first, /after and /after2 alone to reach the handler, {served()} did");
        });
    }

    // Refused on the wire: unanswered, its stream reset with H3_MESSAGE_ERROR.
    private static void AssertResetOnTheWire(H3TestClient client, int status, string what)
        => Assert.True(status != 200 && client.ResetCode == H3MessageError,
            $"{what} was answered {status}, its stream reset with " + (client.ResetCode is ulong code ? $"0x{code:x}" : "nothing"));

    private static H3TestClient ServeOverQuic(bool bodyReader, out Func<int> served, Nghttp3Options? options = null)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var engine = TestServer.Own(new QuicEngine(certPath, keyPath, cidLength: 8, alpn: ["h3"]));
        var count = new Served();
        served = () => Volatile.Read(ref count.Count);

        (_, int udpPort) = TestServer.StartDatagram(
            onDatagram: null,
            quicFactory: engine.CreateFactory(),
            quicHandle: bodyReader
                ? (_, conn) => new Nghttp3Connection(conn, options).RunAsync(async (Nghttp3Request _, Nghttp3BodyReader body) =>
                {
                    try
                    {
                        while (!(await body.ReadAsync()).IsEmpty)
                        {
                        }
                    }
                    catch (IOException)
                    {
                        return Nghttp3Response.Text("cut off");   // a refused request: never sent
                    }
                    Interlocked.Increment(ref count.Count);
                    return Nghttp3Response.Text("ok");
                })
                : (_, conn) => new Nghttp3Connection(conn, options).RunAsync(_ =>
                {
                    Interlocked.Increment(ref count.Count);
                    return Nghttp3Response.Text("ok");
                }));

        return Connect(udpPort);
    }

    private sealed class UploadCounts
    {
        public int Read;
        public int Raised;
        public int Whole;
    }

    // A handler that takes a body reader and reads it to its end, counting what its reads gave it.
    private static H3TestClient ServeUploadsOverQuic(UploadCounts counts)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var engine = TestServer.Own(new QuicEngine(certPath, keyPath, cidLength: 8, alpn: ["h3"]));

        (_, int udpPort) = TestServer.StartDatagram(
            onDatagram: null,
            quicFactory: engine.CreateFactory(),
            quicHandle: (_, conn) => new Nghttp3Connection(conn).RunAsync(async (Nghttp3Request _, Nghttp3BodyReader body) =>
            {
                try
                {
                    ReadOnlyMemory<byte> chunk;
                    while (!(chunk = await body.ReadAsync()).IsEmpty)
                    {
                        Interlocked.Add(ref counts.Read, chunk.Length);
                    }
                }
                catch (IOException)
                {
                    Interlocked.Increment(ref counts.Raised);
                    return Nghttp3Response.Text("cut off");   // a refused request: never sent
                }
                Interlocked.Increment(ref counts.Whole);
                return Nghttp3Response.Text("ok");
            }));

        return Connect(udpPort);
    }

    private static H3TestClient Connect(int udpPort)
    {
        var client = new H3TestClient("127.0.0.1", udpPort);
        client.Connect();
        Assert.True(client.CompleteHandshake(timeoutMs: 5000), "handshake did not complete");
        return client;
    }

    // --- a value no field may carry -----------------------------------------------------------------

    private static void RegisterValueCharacters(Runner runner)
    {
        // RFC 9114 10.3 makes these malformed. nghttp3 drops the field rather than refusing the request,
        // which keeps the value from the handler as surely: the property that matters behind it.
        foreach ((string name, string value) in new[]
        {
            ("CR LF", "b\r\ntransfer-encoding: chunked"),
            ("a lone LF", "b\nc"),
            ("a lone CR", "b\rc"),
            ("NUL", "b\0c"),
        })
        {
            string shape = name;
            byte[] stream = Headers([.. Get, .. Literal("x-a", value)]);

            runner.Test($"nghttp3: a field value carrying {shape} never reaches a handler", () =>
            {
                Outcome outcome = Serve(stream);
                Assert.True(outcome.Fault is null, $"the run loop faulted: {outcome.Fault}");
                Assert.True(outcome.Completed, "the run loop should complete inline once the transport closes");
                Assert.True(!outcome.Handed.Any(h => h.Contains("x-a=", StringComparison.Ordinal)),
                    $"the handler was handed the value: [{string.Join(" | ", outcome.Handed)}]");
                Assert.True(outcome.Handed.Any(h => h.StartsWith("4 ", StringComparison.Ordinal)),
                    $"the well-formed request on stream 4 was not served: [{string.Join(" | ", outcome.Handed)}]");
                Assert.True(outcome.ClosedWith is null, $"one malformed request closed the connection with 0x{outcome.ClosedWith:x}");
            });
        }
    }

    // --- controls -----------------------------------------------------------------------------------

    private static void RegisterControls(Runner runner)
    {
        // What the refusals above must not catch: te: trailers, a lowercase name with punctuation, a
        // value with inner spaces, and an authority given as host rather than :authority (RFC 9114 4.3.1).
        byte[] fine = [.. Get, .. Literal("te", "trailers"), .. Literal("x-trace-id", "a b;c=1")];
        byte[] host = [0xD1, 0xD7, 0xC1, .. Literal("host", "localhost")];

        runner.Test("control: nghttp3 serves te: trailers, a lowercase name with punctuation, inner spaces and a host in place of :authority", () =>
        {
            foreach ((byte[] section, string[] expected) in new[]
            {
                (fine, new[] { "te=trailers", "x-trace-id=a b;c=1" }),
                (host, new[] { "host=localhost" }),
            })
            {
                Outcome outcome = Serve(Headers(section));
                Assert.True(outcome.Fault is null, $"the run loop faulted: {outcome.Fault}");
                Assert.True(outcome.Resets.Count == 0, $"a well-formed request was reset: [{Describe(outcome.Resets)}]");
                Assert.True(outcome.Handed.Count == 2 && outcome.Handed[0].StartsWith("0 GET /", StringComparison.Ordinal),
                    $"both requests should be served, got [{string.Join(" | ", outcome.Handed)}]");
                Assert.True(expected.All(field => outcome.Handed[0].Contains(field, StringComparison.Ordinal)),
                    $"stream 0 reached its handler without [{string.Join(", ", expected)}]: {outcome.Handed[0]}");
                Assert.True(outcome.ClosedWith is null, $"the connection was closed with 0x{outcome.ClosedWith:x}");
            }
        });

        runner.Test("control: a malformed request nghttp3 decodes off the QPACK encoder stream still closes the connection, as nothing names its stream", () =>
        {
            // Stream 0's field section waits on dynamic-table entry 0 (Required Insert Count 1, encoded
            // as 2 against a 4096-byte table), and its last line refers to it. The encoder stream then
            // sets a 64-byte capacity and inserts connection: keep-alive there. nghttp3 decodes the
            // request while it reads the encoder stream, and reports the refusal from there: resetting
            // the stream it came from would reset the encoder stream, a critical one.
            byte[] section = [0x02, 0x00, .. Get, 0x80];
            byte[] blocked = [.. Varint(0x01), .. Varint(section.Length), .. section];
            byte[] encoder = [0x02, 0x3F, 0x21, 0x4A, .. "connection"u8, 0x0A, .. "keep-alive"u8];

            var quic = new RecordingQuic();
            Assert.True(quic.EnqueueStreamData(0, blocked, true), "the recv ring rejected the item");
            Assert.True(quic.EnqueueStreamData(2, encoder, false), "the recv ring rejected the item");

            int served = 0;
            Task run = new Nghttp3Connection(quic, DynamicTable)
                .RunAsync(_ =>
                {
                    served++;
                    return Nghttp3Response.Text("ok");
                });

            Assert.True(run.IsCompleted, "the run loop kept going after nghttp3 refused a request it could not place");
            Assert.Equal(0, served);
            Assert.True(quic.Resets.Count == 0, $"expected no stream reset, got [{Describe(quic.Resets)}]");
            AssertClosedWith(quic, H3MessageError, "H3_MESSAGE_ERROR");
        });
    }

    // --- rigs ---------------------------------------------------------------------------------------

    private sealed record Outcome(RecordingQuic Quic, List<string> Handed, bool Completed, Exception? Fault)
    {
        public List<(long StreamId, ulong Code)> Resets => Quic.Resets;

        public ulong? ClosedWith => Quic.ClosedWith;
    }

    /// <summary>Stream 0 carries <paramref name="pieces"/>, one read each, and its fin; stream 4 a well-formed GET. Both to a buffered handler.</summary>
    private static Outcome Serve(params byte[][] pieces)
    {
        var items = new List<(long, byte[], bool)>();
        for (int i = 0; i < pieces.Length; i++)
        {
            items.Add((0, pieces[i], i == pieces.Length - 1));
        }
        items.Add((4, Headers(Get), true));
        return ServeItems(null, [.. items]);
    }

    /// <summary>Each item read in its turn, then the transport closed, to a buffered handler.</summary>
    private static Outcome ServeItems(Nghttp3Options? options, params (long StreamId, byte[] Bytes, bool Fin)[] items)
    {
        var quic = new RecordingQuic();
        foreach ((long streamId, byte[] bytes, bool fin) in items)
        {
            Assert.True(quic.EnqueueStreamData(streamId, bytes, fin), "the recv ring rejected the item");
        }
        quic.MarkClosed();

        var handed = new List<string>();
        Task run = new Nghttp3Connection(quic, options).RunAsync(request =>
        {
            var fields = new List<(ReadOnlyMemory<byte>, ReadOnlyMemory<byte>)>();
            foreach (KeyValuePair<ReadOnlyMemory<byte>, ReadOnlyMemory<byte>> field in request.Headers.AsSpan())
            {
                fields.Add((field.Key, field.Value));
            }
            handed.Add(Describe(request.StreamId, request.Method, request.Path, fields));
            return Nghttp3Response.Text("ok");
        });
        return new Outcome(quic, handed, run.IsCompleted, run.Exception?.GetBaseException());
    }

    private static void Feed(RecordingQuic quic, params byte[][] pieces)
    {
        for (int i = 0; i < pieces.Length; i++)
        {
            Assert.True(quic.EnqueueStreamData(0, pieces[i], fin: i == pieces.Length - 1), "the recv ring rejected the item");
        }
        Assert.True(quic.EnqueueStreamData(4, Headers(Get), true), "the recv ring rejected the item");
        quic.MarkClosed();
    }

    private static string Describe(long streamId, ReadOnlyMemory<byte> method, ReadOnlyMemory<byte> path,
        IEnumerable<(ReadOnlyMemory<byte> Name, ReadOnlyMemory<byte> Value)> fields)
    {
        var line = new StringBuilder($"{streamId} {Encoding.ASCII.GetString(method.Span)} {Encoding.ASCII.GetString(path.Span)}");
        foreach ((ReadOnlyMemory<byte> name, ReadOnlyMemory<byte> value) in fields)
        {
            line.Append(' ').Append(Encoding.ASCII.GetString(name.Span)).Append('=')
                .Append(Encoding.ASCII.GetString(value.Span).Replace("\r", "\\r").Replace("\n", "\\n").Replace("\0", "\\0"));
        }
        return line.ToString();
    }

    private static string Describe(List<(long StreamId, ulong Code)> resets)
        => string.Join(", ", resets.Select(r => $"{r.StreamId}:0x{r.Code:x}"));

    // --- wire builders ------------------------------------------------------------------------------

    /// <summary>A HEADERS frame around field lines: the section prefix 00 00 (Required Insert Count 0, Base 0), then the lines.</summary>
    private static byte[] Headers(byte[] lines) => HeadersWith([0x00, 0x00], lines);

    /// <summary>A HEADERS frame around a field section: <paramref name="prefix"/> (Required Insert Count and Base), then the lines.</summary>
    private static byte[] HeadersWith(byte[] prefix, byte[] lines)
    {
        byte[] section = [.. prefix, .. lines];
        return [.. Varint(0x01), .. Varint(section.Length), .. section];
    }

    /// <summary>A DATA frame carrying <paramref name="payload"/>.</summary>
    private static byte[] Data(ReadOnlySpan<byte> payload) => [.. Varint(0x00), .. Varint(payload.Length), .. payload];

    /// <summary>A Literal Field Line With Literal Name (RFC 9204 4.5.6), neither part Huffman-coded.</summary>
    private static byte[] Literal(string name, string value)
    {
        byte[] n = Encoding.Latin1.GetBytes(name);
        byte[] v = Encoding.Latin1.GetBytes(value);
        return [.. PrefixInt(0x20, 3, n.Length), .. n, .. PrefixInt(0x00, 7, v.Length), .. v];
    }

    /// <summary>An RFC 7541 5.1 prefixed integer, as QPACK reuses it, with <paramref name="first"/> holding the bits above the prefix.</summary>
    private static byte[] PrefixInt(byte first, int prefixBits, long value)
    {
        int max = (1 << prefixBits) - 1;
        if (value < max)
        {
            return [(byte)(first | value)];
        }

        var bytes = new List<byte> { (byte)(first | max) };
        value -= max;
        while (value >= 0x80)
        {
            bytes.Add((byte)(0x80 | (value & 0x7F)));
            value >>= 7;
        }
        bytes.Add((byte)value);
        return [.. bytes];
    }

    /// <summary>A QUIC variable-length integer (RFC 9000 16) in its shortest form.</summary>
    private static byte[] Varint(long value) => value switch
    {
        < 1L << 6 => [(byte)value],
        < 1L << 14 => [(byte)(0x40 | (value >> 8)), (byte)value],
        < 1L << 30 => [(byte)(0x80 | (value >> 24)), (byte)(value >> 16), (byte)(value >> 8), (byte)value],
        _ => [(byte)(0xC0 | (value >> 56)), (byte)(value >> 48), (byte)(value >> 40), (byte)(value >> 32),
              (byte)(value >> 24), (byte)(value >> 16), (byte)(value >> 8), (byte)value],
    };
}
