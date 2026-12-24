using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using ioxide.http2;
using static Ioxide.Tests.Http2FlowControlTests;

namespace Ioxide.Tests;

/// <summary>An answer that ends before its request does is followed by RST_STREAM(NO_ERROR) after its END_STREAM (RFC 9113 8.1), watched on the wire.</summary>
internal static class Http2EarlyAnswerTests
{
    internal const uint NoError = 0x0;
    internal const uint InternalError = 0x2;
    internal const uint FlowControlError = 0x3;

    public static void Register(Runner runner)
    {
        RegisterResets(runner);
        RegisterControls(runner);
        RegisterCredit(runner);
    }

    private static void RegisterResets(Runner runner)
    {
        runner.Test("h2 early answer: a buffered answer to an upload still arriving is followed by RST_STREAM(NO_ERROR)", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync((_, _) => new ValueTask<Http2Response>(Http2Response.Text("too large", 413)));

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 1000, endStream: false)]);
            AssertAnsweredThenStopped(client.Drain(), streamId: 1, 413, "too large");

            client.Close(run);
        });

        runner.Test("h2 early answer: a streamed answer to an upload still arriving is followed by RST_STREAM(NO_ERROR)", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync((_, _, writer) => Answer(writer, "too large"));

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 1000, endStream: false)]);
            AssertAnsweredThenStopped(client.Drain(), streamId: 1, 413, "too large");

            client.Close(run);
        });

        runner.Test("h2 early answer: a handler that runs on after its answer is reset once it returns, and the reset is written", () =>
        {
            // No flush is running when it returns, and no unread body's credit would start one.
            var later = new TaskCompletionSource();

            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, _, writer) =>
            {
                await Answer(writer, "too large");
                await later.Task;
            });

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1)]);
            List<Frame> frames = client.Drain();
            Assert.True(frames.Any(f => f.StreamId == 1 && f.EndStream), "the answer never ended");
            Assert.True(!frames.Any(f => f.Type == RstStreamFrame), "the stream was reset while its handler, which may still read its body, ran on");

            later.SetResult();
            frames.AddRange(client.Drain());
            AssertAnsweredThenStopped(frames, streamId: 1, 413, "too large");

            client.Close(run);
        });

        runner.Test("h2 early answer: with a flush in flight, the reset still follows END_STREAM, once", () =>
        {
            var later = new TaskCompletionSource();

            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (request, _, writer) =>
            {
                if (request.StreamId == 1)
                {
                    await later.Task;
                }
                await Answer(writer, request.StreamId == 1 ? "too large" : "other");
            });

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 1000, endStream: false), .. Get(3)]);
            Assert.True(client.PendingFlushes == 1, "the pass flush is not in flight");

            later.SetResult();   // answered outside the pass, behind that flush
            AssertAnsweredThenStopped(client.Drain(), streamId: 1, 413, "too large");

            client.Close(run);
        });

        runner.Test("h2 early answer: the 500 of a handler that faulted with its upload still arriving is followed by RST_STREAM(NO_ERROR)", () =>
        {
            var later = new TaskCompletionSource();

            using var client = new StrictClient();
            Task run = client.Connection.RunAsync((_, _) => FaultLater(later.Task));

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 1000, endStream: false)]);
            List<Frame> frames = client.Drain();

            later.SetResult();
            frames.AddRange(client.Drain());
            AssertAnsweredThenStopped(frames, streamId: 1, 500, "");

            client.Close(run);
        });

        runner.Test("h2 early answer: a buffered response that cannot be written is answered 500, and the reset follows it", () =>
        {
            var later = new TaskCompletionSource();

            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, _) =>
            {
                await later.Task;
                return null!;
            });

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 1000, endStream: false)]);
            List<Frame> frames = client.Drain();

            later.SetResult();
            frames.AddRange(client.Drain());
            AssertAnsweredThenStopped(frames, streamId: 1, 500, "");

            client.Close(run);
        });

        runner.Test("h2 early answer: a buffered response that cannot be written, from a handler that never parked, is answered 500, and the reset follows it", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync((_, _) => new ValueTask<Http2Response>((Http2Response)null!));

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 1000, endStream: false)]);
            List<Frame> frames = client.Drain();

            Assert.True(!run.IsCompleted, "the connection ended on a null response");
            AssertAnsweredThenStopped(frames, streamId: 1, 500, "");

            client.Close(run);
        });

        runner.Test("h2: a synchronous handler's response that cannot be written is answered 500 on its own stream, the host is told, and the next stream is served", () =>
        {
            var faults = new List<string>();
            using var client = new StrictClient(new Http2Options { OnHandlerFault = (request, fault) => faults.Add($"stream {request.StreamId}: {fault.GetType().Name}") });
            Task run = client.Connection.RunAsync(request => request.StreamId == 1 ? null! : Http2Response.Text("ok"));

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Get(1), .. Get(3)]);
            List<Frame> frames = client.Drain();

            Assert.True(!run.IsCompleted, "the connection ended on a null response");
            List<Frame> stream = frames.Where(f => f.StreamId == 1).ToList();
            Assert.True(stream is [{ Type: Frame.Headers, EndStream: true }],
                $"stream 1 was sent [{string.Join(", ", stream.Select(f => $"type {f.Type} flags 0x{f.Flags:x}"))}], not one HEADERS that ends it");
            Assert.Equal(500, Status(stream));
            Assert.Equal("ok", Encoding.UTF8.GetString(Frame.Body(frames, 3)));
            Assert.Equal("stream 1: NullReferenceException", string.Join(", ", faults));

            client.Close(run);
        });

        runner.Test("h2: a write refused partway through a synchronous handler's answer ends the connection, and no torn frame goes out", () =>
        {
            using var client = new StrictClient();
            int buffers = -1;
            bool refused = false;
            client.OnBuffer = () =>
            {
                // The second buffer of stream 1's answer is its header block's, behind a frame header already staged.
                if (buffers >= 0 && ++buffers == 2)
                {
                    refused = true;
                    throw new OutOfMemoryException("the write slab cannot grow");
                }
            };
            Task run = client.Connection.RunAsync(request =>
            {
                if (request.StreamId == 1)
                {
                    buffers = 0;
                }
                return Http2Response.Text("ok");
            });

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Get(1), .. Get(3)]);

            Assert.True(refused, "the test never refused a write");
            Assert.True(run.Wait(5_000), "the connection served on after stream 1's HEADERS frame header was staged without its block");
            List<Frame> frames = client.Drain();
            Assert.True(frames.All(f => f.StreamId is not (1 or 3)),
                $"frames went out on the streams of a torn pass: [{string.Join(", ", frames.Select(f => $"stream {f.StreamId} type {f.Type}"))}]");
        });

        runner.Test("h2 early answer: a buffered answer that waited on the client's credit, its request still arriving, is followed by RST_STREAM(NO_ERROR) in the flush of its END_STREAM", () =>
        {
            string answer = new('x', 32 * 1024);                    // twice the client's window for it, so the rest waits on its credit

            using var client = new StrictClient();
            Task run = client.Connection.RunAsync((_, _) => new ValueTask<Http2Response>(Http2Response.Text(answer, 413)));

            client.ReleaseFlush();
            client.Feed([.. Open((InitialWindowSize, 16384)), .. WindowUpdate(0, 1 << 20), .. Post(1), .. Data(1, 1000, endStream: false)]);
            List<Frame> frames = client.Drain();
            Assert.True(!frames.Any(f => f.StreamId == 1 && (f.EndStream || f.Type == RstStreamFrame)),
                "the answer ended, or its stream was reset, before the client had credited the rest of it");

            client.Feed([.. Data(1, 16384, endStream: false), .. WindowUpdate(1, 1 << 20)]);   // a client that reads its answer while it uploads
            while (client.PendingFlushes > 0)
            {
                List<Frame> sent = Frame.Walk(client.ReleaseFlush());
                Assert.Equal(sent.Any(f => f.StreamId == 1 && f.EndStream), sent.Any(f => f.StreamId == 1 && f.Type == RstStreamFrame));
                frames.AddRange(sent);
            }
            AssertAnsweredThenStopped(frames, streamId: 1, 413, answer);

            client.Close(run);
        });
    }

    private static void RegisterControls(Runner runner)
    {
        runner.Test("control: an answer to a request its last DATA ended is not followed by a reset", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, body, writer) =>
            {
                while (!(await body.ReadAsync()).IsEmpty)
                {
                }
                await Answer(writer, "read it all");
            });

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 1000, endStream: true)]);
            AssertAnsweredNotReset(client.Drain(), "read it all");

            client.Close(run);
        });

        runner.Test("control: an answer to a request its trailers ended is not followed by a reset", () =>
        {
            var later = new TaskCompletionSource();

            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, _) =>
            {
                await later.Task;
                return Http2Response.Text("late", 413);
            });

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 100, endStream: false), .. Trailers(1)]);
            List<Frame> frames = client.Drain();

            later.SetResult();
            frames.AddRange(client.Drain());
            AssertAnsweredNotReset(frames, "late");

            client.Close(run);
        });

        runner.Test("control: an answer to a request an empty DATA ended is not followed by a reset", () =>
        {
            var later = new TaskCompletionSource();

            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, _, writer) =>
            {
                await later.Task;
                await Answer(writer, "late");
            });

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 100, endStream: false), .. Data(1, 0, endStream: true)]);
            List<Frame> frames = client.Drain();

            later.SetResult();
            frames.AddRange(client.Drain());
            AssertAnsweredNotReset(frames, "late");

            client.Close(run);
        });
        runner.Test("control: a buffered answer that waited on the client's credit, to a request that had ended, is not followed by a reset", () =>
        {
            string answer = new('x', 32 * 1024);

            // With a body reader the request is still in the stream table when its answer parks; without one it left at its END_STREAM.
            foreach (bool reader in new[] { true, false })
            {
                using var client = new StrictClient();
                Task run = reader
                    ? client.Connection.RunAsync((_, _) => new ValueTask<Http2Response>(Http2Response.Text(answer, 413)))
                    : client.Connection.RunAsync(_ => Http2Response.Text(answer, 413));

                client.ReleaseFlush();
                client.Feed([.. Open((InitialWindowSize, 16384)), .. WindowUpdate(0, 1 << 20), .. Post(1), .. Data(1, 1000, endStream: true)]);
                List<Frame> frames = client.Drain();
                Assert.True(!frames.Any(f => f.StreamId == 1 && f.EndStream), "the answer ended before the client had credited the rest of it");

                client.Feed(WindowUpdate(1, 1 << 20));
                frames.AddRange(client.Drain());
                AssertAnsweredNotReset(frames, answer);

                client.Close(run);
            }
        });
    }

    private static void RegisterCredit(Runner runner)
    {
        runner.Test("h2 early answer: DATA in flight after the reset counts against the connection, and is never credited on its closed stream", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync((_, _) => new ValueTask<Http2Response>(Http2Response.Text("too large", 413)));

            client.ReleaseFlush();
            client.Feed([.. Open(), .. Post(1), .. Data(1, 1000, endStream: false)]);
            AssertAnsweredThenStopped(client.Drain(), streamId: 1, 413, "too large");

            client.Feed(Data(1, 16384, endStream: false));   // sent before the client saw the reset
            List<Frame> after = client.Drain();

            Assert.Equal(0, Credit(after, 0));   // charged on arrival; the top-up below a quarter returns it
            Assert.True(!after.Any(f => f.StreamId == 1),
                $"after its RST_STREAM, stream 1 was sent [{string.Join(", ", after.Where(f => f.StreamId == 1).Select(f => $"type {f.Type}"))}] (RFC 9113 5.1)");

            client.Close(run);
        });

        runner.Test("h2 early answer: an upload still arriving behind a buffered answer parked on credit is credited nothing, and a client that credits the answer gets it whole", () =>
        {
            byte[] answer = new byte[64 * 1024];

            using var client = new StrictClient();
            Task run = client.Connection.RunAsync((_, _) => new ValueTask<Http2Response>(new Http2Response { Status = 413, Body = answer }));

            client.ReleaseFlush();
            client.Feed([.. Open((InitialWindowSize, 16384)), .. WindowUpdate(0, 1 << 20), .. Post(1), .. Data(1, 1000, endStream: false)]);
            List<Frame> frames = client.Drain();
            Assert.Equal(16384, Frame.Body(frames, 1).Length);   // one stream window, then parked

            // Its handler is done with the request, so what still arrives is dropped and its window stays shut.
            client.Feed(Fill(1, 4 * 16384));
            List<Frame> dropped = client.Drain();
            Assert.Equal(0, Credit(dropped, 1));

            client.Feed(WindowUpdate(1, 1 << 20));               // a client that reads its answer while it uploads
            frames.AddRange(dropped);
            frames.AddRange(client.Drain());
            Assert.True(Frame.Body(frames, 1).Length == answer.Length && frames.Last(f => f is { Type: Frame.Data, StreamId: 1 }).EndStream,
                $"the answer came to {Frame.Body(frames, 1).Length} of {answer.Length} bytes once the client credited it");

            client.Close(run);
        });
    }

    // The answer whole and RST_STREAM(NO_ERROR) after its END_STREAM, as the stream's last frame.
    internal static void AssertAnsweredThenStopped(List<Frame> frames, int streamId, int status, string body)
    {
        List<Frame> stream = frames.Where(f => f.StreamId == streamId).ToList();
        int end = stream.FindIndex(f => f.EndStream && f.Type is Frame.Data or Frame.Headers);
        int reset = stream.FindIndex(f => f.Type == RstStreamFrame);

        Assert.True(end >= 0, "the answer never ended");
        Assert.Equal(status, Status(stream));
        Assert.Equal(body, Encoding.UTF8.GetString(Frame.Body(stream, streamId)));
        Assert.True(reset >= 0,
            "the answer ended with its request still arriving, and no RST_STREAM asked the client to stop uploading");
        Assert.True(reset > end && reset == stream.Count - 1,
            $"RST_STREAM was frame {reset} of the stream's {stream.Count} and its END_STREAM frame {end}: a reset ahead of the end cuts the answer off");

        uint code = BinaryPrimitives.ReadUInt32BigEndian(stream[reset].Payload);
        Assert.True(code == NoError, $"the stream was reset with 0x{code:x}, where NO_ERROR leaves the client its answer");
    }

    private static void AssertAnsweredNotReset(List<Frame> frames, string body)
    {
        Assert.Equal(body, Encoding.UTF8.GetString(Frame.Body(frames, 1)));
        Assert.True(frames.Any(f => f.StreamId == 1 && f.EndStream), "the answer never ended");
        Assert.True(!frames.Any(f => f.Type == RstStreamFrame), "a request that had ended was reset");
    }

    // :status as the encoder writes it first in the block: indexed for 200 and 500, a literal with its static name otherwise.
    private static int Status(List<Frame> stream)
    {
        byte[] block = stream.First(f => f.Type == Frame.Headers).Payload;
        return block[0] switch
        {
            0x88 => 200,
            0x8E => 500,
            0x08 => int.Parse(Encoding.ASCII.GetString(block, 2, block[1])),
            _ => -1,
        };
    }

    internal static uint[] Resets(List<Frame> frames, int streamId)
        => frames.Where(f => f.StreamId == streamId && f.Type == RstStreamFrame)
                 .Select(f => BinaryPrimitives.ReadUInt32BigEndian(f.Payload)).ToArray();

    private static async ValueTask<Http2Response> FaultLater(Task later)
    {
        await later;
        throw new InvalidOperationException("the handler gave up");
    }

    internal static ValueTask Answer(Http2ResponseWriter writer, string body)
    {
        writer.WriteHeaders(new Http2Response { Status = 413 });
        writer.Write(Encoding.UTF8.GetBytes(body));
        return writer.CompleteAsync();
    }

    // A POST that opens a stream with its body still to come. Static-table HPACK only: 0x83 :method POST, 0x86 :scheme http, 0x84 :path /.
    internal static byte[] Data(int streamId, int length, bool endStream)
        => FrameBytes(0x0, endStream ? (byte)0x1 : (byte)0x0, streamId, new byte[length]);

    // 0x90 is static 16, accept-encoding: gzip, deflate - a regular field, as trailers carry.
    private static byte[] Trailers(int streamId) => FrameBytes(0x1, 0x5, streamId, [0x90]);
}
