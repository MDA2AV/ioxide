using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text;
using ioxide.http2;
using static Ioxide.Tests.Http2ControlFrameTests;
using static Ioxide.Tests.Http2FlowControlTests;

namespace Ioxide.Tests;

/// <summary>
/// A client's GOAWAY, with requests of its own in flight. Its last-stream-id is about streams the
/// SERVER opened, which this one never does; the client's own streams are untouched, and RFC 9113 6.8
/// describes exactly this as a graceful shutdown: "maintaining the connection in an 'open' state until
/// all in-progress streams complete". A client that shuts down that way - Go's ClientConn.Shutdown
/// sends GOAWAY, then waits for its requests - has to get its answers, and the connection then closes
/// on its own. A GOAWAY carrying an error code reports a connection error, after which the client closes
/// the connection (5.4.1), so that one still ends it at once.
/// </summary>
/// <remarks>
/// Over StrictClient, whose input is a default Pipe: the connection's own close shows here as the end of its writing,
/// its output completed, wherever the last stream ends; the client's close then ends the run. Http2PeerGoAwayWireTests
/// (E2E) has the same over a real socket, on ioxide's TCP and TLS pipes.
/// </remarks>
internal static class Http2PeerGoAwayTests
{
    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_writerPool")]
    private static extern ref Stack<Http2ResponseWriter> WriterPool(Http2Connection connection);

    public static void Register(Runner runner)
    {
        RegisterInFlight(runner);
        RegisterCredit(runner);
        RegisterNewStreams(runner);
        RegisterClose(runner);
        RegisterErrors(runner);
    }

    // ---------------------------------------------------------------- what was in flight is answered

    private static void RegisterInFlight(Runner runner)
    {
        runner.Test("h2 GOAWAY: a request in flight when the client sends GOAWAY(NO_ERROR) is still answered, whole", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Open(), .. Get(1)]);
            List<Frame> frames = client.Drain();

            client.Feed(Http2Wire.GoAwayFrame(lastStreamId: 0, Http2Wire.NoError));   // no stream of the server's to keep
            frames.AddRange(client.Drain());

            // The handler answers once the GOAWAY is in, as one waiting on a database would.
            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            client.Close(run);

            string shape = Http2Wire.Shape(frames, 1);
            Assert.True(frames.Any(f => f is { Type: Http2Wire.Headers, StreamId: 1 }), $"stream 1, in flight at the client's GOAWAY, was never answered: [{shape}]");
            Assert.Equal("answered", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.True(frames.Any(f => f.StreamId == 1 && f.Type == Http2Wire.Data && f.EndStream), $"stream 1 never ended: [{shape}]");
        });

        runner.Test("h2 GOAWAY: a streamed response under way when the client sends GOAWAY(NO_ERROR) runs on to its END_STREAM, and then the connection closes", () =>
        {
            using var client = new StrictClient();
            var more = new TaskCompletionSource();
            Task run = client.Connection.RunAsync(async (_, writer) =>
            {
                writer.WriteHeaders(new Http2Response { Status = 200 });
                writer.Write("first, "u8);
                await writer.FlushAsync();
                await more.Task;   // still producing when the GOAWAY comes
                writer.Write("then the rest"u8);
                await writer.CompleteAsync();
            });

            client.Feed([.. Open(), .. Get(1)]);
            List<Frame> frames = client.Drain();
            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            frames.AddRange(client.Drain());

            more.SetResult();
            frames.AddRange(client.Drain());

            Assert.Equal("first, then the rest", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
            Assert.Equal("GOAWAY 1 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once the stream the client waited on had ended");
            client.Close(run);
        });

        foreach (string handlerShape in new[] { "buffered", "with a body reader", "with a body reader and a writer" })
        {
            string shape = handlerShape;
            runner.Test($"h2 GOAWAY ({shape}): a request whose body is still arriving at the client's GOAWAY takes the rest of it, credited as before, and is answered", () =>
            {
                // A window of 16 KiB is credited in steps of 4 KiB.
                using var client = new StrictClient(new Http2Options { InitialWindowSize = 16384 });
                Task run = shape switch
                {
                    "buffered" => client.Connection.RunAsync(request => Http2Response.Text($"{request.Body.Length} bytes")),
                    "with a body reader" => client.Connection.RunAsync(async (Http2Request _, Http2BodyReader body) =>
                    {
                        var read = new Tally();
                        await ReadAll(body, read);
                        return Http2Response.Text($"{read.Bytes} bytes");
                    }),
                    _ => client.Connection.RunAsync(async (Http2Request _, Http2BodyReader body, Http2ResponseWriter writer) =>
                    {
                        var read = new Tally();
                        await ReadAll(body, read);
                        writer.WriteHeaders(new Http2Response { Status = 200 });
                        writer.Write(Encoding.ASCII.GetBytes($"{read.Bytes} bytes"));
                        await writer.CompleteAsync();
                    }),
                };

                client.Feed([.. Open(), .. Post(1), .. Data(1, 1000, endStream: false)]);
                List<Frame> frames = client.Drain();
                client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
                frames.AddRange(client.Drain());

                client.Feed(Data(1, 8192, endStream: false));
                List<Frame> afterGoAway = client.Drain();
                Assert.True(afterGoAway.Any(f => f is { Type: Http2Wire.WindowUpdate, StreamId: 1 }),
                    "the body that arrived after the client's GOAWAY was never credited, so its upload would stall");
                frames.AddRange(afterGoAway);

                client.Feed(Data(1, 464, endStream: true));
                frames.AddRange(client.Drain());

                Assert.Equal("9656 bytes", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
                Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
                Assert.Equal("GOAWAY 1 0x0", Errors(frames));
                client.Close(run);
            });
        }

        runner.Test("h2 GOAWAY: a handler with a body reader that has read its body and answers outside a read pass is answered, and then the connection closes", () =>
        {
            // The upload's usual shape: the body is read whole, stored, and only then answered. Its stream is still
            // in _streams until it is retired, so the close has to be looked for after that, not before.
            using var client = new StrictClient();
            var stored = new TaskCompletionSource();
            Task run = client.Connection.RunAsync(async (Http2Request _, Http2BodyReader body) =>
            {
                var read = new Tally();
                await ReadAll(body, read);
                await stored.Task;
                return Http2Response.Text($"{read.Bytes} bytes");
            });

            client.Feed([.. Open(), .. Post(1), .. Data(1, 100, endStream: true), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();
            Assert.True(!run.IsCompleted && Errors(frames) == "", $"the connection closed with stream 1 still to answer: [{Errors(frames)}]");

            stored.SetResult();
            frames.AddRange(client.Drain());
            Assert.Equal("100 bytes", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.Equal("GOAWAY 1 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once the stream the client waited on was answered");
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: a second GOAWAY(NO_ERROR), carrying debug data, changes nothing: the request in flight is still answered", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Open(), .. Get(1), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();
            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError, "shutting down"u8));
            frames.AddRange(client.Drain());
            Assert.True(!run.IsCompleted, "a second GOAWAY(NO_ERROR) ended the connection with a stream in flight");

            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            Assert.Equal("answered", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
            Assert.Equal("GOAWAY 1 0x0", Errors(frames));
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: a handler that throws after the client's GOAWAY still answers 500, and then the connection closes", () =>
        {
            using var client = new StrictClient(new Http2Options { OnHandlerFault = (_, _) => { } });
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Open(), .. Get(1), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();

            gate.SetException(new InvalidOperationException("the database went away"));
            frames.AddRange(client.Drain());
            Assert.True(frames.Any(f => f is { Type: Http2Wire.Headers, StreamId: 1 } && f.EndStream), $"stream 1 got no 500: [{Http2Wire.Shape(frames, 1)}]");
            Assert.Equal("GOAWAY 1 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once the stream the client waited on was answered");
            client.Close(run);
        });
    }

    // ---------------------------------------------------------------- answers waiting on flow-control credit

    private static void RegisterCredit(Runner runner)
    {
        runner.Test("h2 GOAWAY: an answer waiting on flow-control credit at the client's GOAWAY goes out whole once credited, and then the connection closes", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(_ => new Http2Response { Status = 200, Body = new byte[64 * 1024] });

            client.Feed([.. Open((InitialWindowSize, 16384)), .. WindowUpdate(0, 1 << 20), .. Get(1)]);
            List<Frame> frames = client.Drain();
            Assert.Equal(16384, Frame.Body(frames, 1).Length);   // one stream window, and the rest waits on credit

            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            frames.AddRange(client.Drain());
            Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with an answer still waiting on credit");

            // The rest is past the writer's coalesce limit, so it goes out on a flush of its own and ends after this pass.
            client.Feed(WindowUpdate(1, 1 << 20));
            frames.AddRange(client.Drain());
            Assert.Equal(64 * 1024, Frame.Body(frames, 1).Length);
            Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
            Assert.Equal("GOAWAY 1 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once the answer the client waited on had gone out");
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: a streamed answer waiting on stream credit at the client's GOAWAY goes out whole once credited, and then the connection closes", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, writer) =>
            {
                writer.WriteHeaders(new Http2Response { Status = 200 });
                writer.Write(new byte[64 * 1024]);
                await writer.CompleteAsync();
            });

            client.Feed([.. Open((InitialWindowSize, 16384)), .. WindowUpdate(0, 1 << 20), .. Get(1)]);
            List<Frame> frames = client.Drain();
            Assert.Equal(16384, Frame.Body(frames, 1).Length);   // one stream window, and the writer waits on credit

            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            frames.AddRange(client.Drain());
            Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with a streamed answer waiting on credit");

            client.Feed(WindowUpdate(1, 1 << 20));
            frames.AddRange(client.Drain());
            Assert.Equal(64 * 1024, Frame.Body(frames, 1).Length);
            Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
            Assert.Equal("GOAWAY 1 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once the streamed answer had gone out");
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: an answer waiting on connection credit at the client's GOAWAY goes out whole once stream 0 is credited, and then the connection closes", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(_ => new Http2Response { Status = 200, Body = new byte[100 * 1024] });

            client.Feed([.. Open((InitialWindowSize, 1 << 20)), .. Get(1)]);   // the connection window stays at 65535
            List<Frame> frames = client.Drain();
            Assert.Equal(65535, Frame.Body(frames, 1).Length);

            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            frames.AddRange(client.Drain());
            Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with an answer waiting on connection credit");

            client.Feed(WindowUpdate(0, 1 << 20));
            frames.AddRange(client.Drain());
            Assert.Equal(100 * 1024, Frame.Body(frames, 1).Length);
            Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
            Assert.Equal("GOAWAY 1 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once the answer the client waited on had gone out");
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: an answer waiting on credit is kept through a GOAWAY(NO_ERROR), and let go when the client then closes without crediting it", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(_ => new Http2Response { Status = 200, Body = new byte[64 * 1024] });

            client.ReleaseFlush();
            client.Feed([.. Open((InitialWindowSize, 16384)), .. WindowUpdate(0, 1 << 20), .. Get(1)]);
            Assert.Equal(16384, Frame.Body(client.Drain(), 1).Length);

            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            Assert.True(WriterPool(client.Connection).Count == 0 && !run.IsCompleted, "the GOAWAY(NO_ERROR) let go of the answer waiting on credit");

            client.Close(run);
            Assert.True(WriterPool(client.Connection).Count == 1, "the connection ended at the client's close with its answer still waiting on credit");
        });
    }

    // ---------------------------------------------------------------- streams opened after the GOAWAY

    private static void RegisterNewStreams(Runner runner)
    {
        runner.Test("h2 GOAWAY: a stream opened after the client's GOAWAY is refused with REFUSED_STREAM and its block still decoded, so the trailers of a request in flight decode against the table it changed", () =>
        {
            using var client = new StrictClient();
            var dispatched = new List<string>();
            Task run = client.Connection.RunAsync(request =>
            {
                string trailer = request.TryGetHeader("x-a"u8, out ReadOnlyMemory<byte> value) ? Encoding.ASCII.GetString(value.Span) : "(none)";
                dispatched.Add($"{request.StreamId} x-a={trailer}");
                return Http2Response.Text($"{request.Body.Length} bytes");
            });

            client.Feed([.. Open(), .. Post(1), .. Data(1, 10, endStream: false)]);
            List<Frame> frames = client.Drain();

            // After the GOAWAY the trailers of a request in flight are the only blocks decoded for keeps. Stream 3, refused,
            // adds x-a: b to the dynamic table as entry 62, and stream 1's trailers name it by that index: a refusal that
            // skipped decoding 3's block would leave the table short, and fail the connection with COMPRESSION_ERROR.
            client.Feed([
                .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError),
                .. FrameBytes(Http2Wire.Headers, Http2Wire.EndHeaders | Http2Wire.EndStream, 3, [0x82, 0x86, 0x84, 0x40, 3, .. "x-a"u8.ToArray(), 1, (byte)'b']),
                .. FrameBytes(Http2Wire.Headers, Http2Wire.EndHeaders | Http2Wire.EndStream, 1, [0xbe]),
            ]);
            frames.AddRange(client.Drain());

            Assert.Equal("1 x-a=b", string.Join(", ", dispatched));
            Assert.Equal("10 bytes", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.Equal("RST_STREAM 3 0x7, GOAWAY 3 0x0", Errors(frames));
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: a stream opened after the client's GOAWAY with its block over HEADERS and CONTINUATION is refused, and the one in flight still answered", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Open(), .. Get(1)]);
            List<Frame> frames = client.Drain();
            client.Feed([
                .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError),
                .. FrameBytes(Http2Wire.Headers, Http2Wire.EndStream, 3, [0x82]),
                .. FrameBytes(Http2Wire.Continuation, Http2Wire.EndHeaders, 3, [0x86, 0x84]),
            ]);
            frames.AddRange(client.Drain());
            Assert.Equal("RST_STREAM 3 0x7", Errors(frames));

            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            Assert.Equal("answered", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.Equal("RST_STREAM 3 0x7, GOAWAY 3 0x0", Errors(frames));
            client.Close(run);
        });
    }

    // ---------------------------------------------------------------- when the connection ends

    private static void RegisterClose(Runner runner)
    {
        runner.Test("h2 GOAWAY: the connection closes, with a GOAWAY(NO_ERROR) of its own, once the last stream in flight at the client's GOAWAY is answered, and at once when none is", () =>
        {
            // One gate per handler, so each resumes inline on this thread as it is released.
            var gates = new Dictionary<int, TaskCompletionSource<Http2Response>> { [1] = new(), [3] = new() };
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(request => new ValueTask<Http2Response>(gates[request.StreamId].Task));

            client.Feed([.. Open(), .. Get(1), .. Get(3), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();

            gates[1].SetResult(Http2Response.Text("one"));
            frames.AddRange(client.Drain());
            Assert.True(!run.IsCompleted && Errors(frames) == "", $"the connection closed with stream 3 still in flight: [{Errors(frames)}]");

            gates[3].SetResult(Http2Response.Text("three"));
            frames.AddRange(client.Drain());
            Assert.Equal("one", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.Equal("three", Encoding.ASCII.GetString(Frame.Body(frames, 3)));
            Assert.True(frames[^1].Type == Http2Wire.GoAway, $"the GOAWAY did not come last: [{Http2Wire.Shape(frames, 3)}] then [{Errors(frames)}]");
            Assert.Equal("GOAWAY 3 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once the last stream the client waited on was answered");
            client.Close(run);

            // Nothing in flight, as when nghttp ends a session: the GOAWAY is answered, and the connection closes.
            using var idle = new StrictClient();
            Task idleRun = idle.Connection.RunAsync(_ => Http2Response.Text("answered"));
            idle.Feed([.. Open(), .. Get(1)]);
            List<Frame> idleFrames = idle.Drain();
            idle.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            idleFrames.AddRange(idle.Drain());
            Assert.Equal("GOAWAY 1 0x0", Errors(idleFrames));
            Assert.True(idle.OutputCompleted, "the connection did not end its writing after a GOAWAY that found no stream in flight");
            idle.Close(idleRun);
        });

        runner.Test("h2 GOAWAY: two answers finished in one turn after the client's GOAWAY, the second queued behind the first's flush, both go out, then the GOAWAY, and only then is the output completed", () =>
        {
            var gates = new Dictionary<int, TaskCompletionSource<Http2Response>> { [1] = new(), [3] = new() };
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(request => new ValueTask<Http2Response>(gates[request.StreamId].Task));

            client.Feed([.. Open(), .. Get(1), .. Get(3), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();

            // The first answer's flush is in flight, held, when the second is written: the second, and the GOAWAY of the
            // close it decides, wait in the queue behind it. Completed now, the output would refuse them.
            gates[1].SetResult(Http2Response.Text("one"));
            gates[3].SetResult(Http2Response.Text("three"));
            Assert.True(client.PendingFlushes == 1, $"{client.PendingFlushes} flushes in flight, not the first answer's alone");
            Assert.True(!client.OutputCompleted, "the output was completed with an answer and the GOAWAY still queued behind a flush");

            frames.AddRange(client.Drain());
            Assert.Equal("one", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.Equal("three", Encoding.ASCII.GetString(Frame.Body(frames, 3)));
            Assert.True(frames[^1].Type == Http2Wire.GoAway, $"the GOAWAY did not come last: [{Http2Wire.Shape(frames, 3)}] then [{Errors(frames)}]");
            Assert.Equal("GOAWAY 3 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once both answers and its GOAWAY were out");
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: a client that resets the last of its streams after its GOAWAY has the connection closed then, though the handler still runs", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Open(), .. Get(1), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();
            Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with a stream in flight");

            client.Feed(RstStream(1, Cancel));
            frames.AddRange(client.Drain());
            Assert.Equal("GOAWAY 1 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing after the client had reset the last stream it waited on");

            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            Assert.True(!frames.Any(f => f.StreamId == 1), $"frames went out on stream 1 after the client had reset it: [{Http2Wire.Shape(frames, 1)}]");
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: the connection still ends when the client closes it before the streams in flight at its GOAWAY are answered", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Open(), .. Get(1), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();
            Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with a stream in flight");

            client.Close(run);   // the end of its input, and the run has to end with it
            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            Assert.True(!frames.Any(f => f.StreamId == 1), $"stream 1 was answered after the client had closed the connection: [{Http2Wire.Shape(frames, 1)}]");
        });
    }

    // ---------------------------------------------------------------- error codes, and GOAWAYs that are wrong

    private static void RegisterErrors(Runner runner)
    {
        // Each after a GOAWAY(NO_ERROR), which on its own would keep the connection for the stream in flight. Any code
        // but NO_ERROR is a connection error, an unknown one too (RFC 9113 7).
        foreach ((uint code, string name) in new[] { (0x1u, "PROTOCOL_ERROR"), (0x2u, "INTERNAL_ERROR"), (0xbu, "ENHANCE_YOUR_CALM"), (0xffu, "the unknown code 0xff") })
        {
            uint error = code;
            string what = name;
            runner.Test($"h2 GOAWAY: a GOAWAY with {what} after a GOAWAY(NO_ERROR) ends the connection at once, its stream in flight unanswered", () =>
            {
                using var client = new StrictClient();
                var gate = new TaskCompletionSource<Http2Response>();
                Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

                client.Feed([.. Open(), .. Get(1), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
                List<Frame> frames = client.Drain();
                Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with a stream in flight");

                // The client has hit a connection error, and closes the connection after it (RFC 9113 5.4.1).
                client.Feed(Http2Wire.GoAwayFrame(0, error));
                frames.AddRange(client.Drain());
                Assert.True(run.Wait(5_000), $"a GOAWAY with {what} left the connection open for the stream in flight");

                gate.SetResult(Http2Response.Text("answered"));
                frames.AddRange(client.Drain());
                Assert.True(!frames.Any(f => f.StreamId == 1), $"stream 1 was answered after the client's GOAWAY with {what}: [{Http2Wire.Shape(frames, 1)}]");
                Assert.Equal("", Errors(frames));   // nothing to tell a client that has ended the connection itself
                client.Close(run);
            });
        }

        foreach ((string what, byte[] goAway, string expected) in new[]
        {
            ("on stream 1", FrameBytes(Http2Wire.GoAway, 0, 1, new byte[8]), "GOAWAY 0 0x1"),    // PROTOCOL_ERROR
            ("of four bytes", FrameBytes(Http2Wire.GoAway, 0, 0, new byte[4]), "GOAWAY 0 0x6"),  // FRAME_SIZE_ERROR
        })
        {
            string where = what;
            byte[] frame = goAway;
            string answer = expected;
            runner.Test($"h2 GOAWAY: a GOAWAY {where} is a connection error, answered with {answer}", () =>
            {
                using var client = new StrictClient();
                Task run = client.Connection.RunAsync(_ => Http2Response.Text("answered"));

                client.Feed([.. Open(), .. frame]);
                List<Frame> frames = client.Drain();
                Assert.True(Errors(frames) == answer, $"a GOAWAY {where} was answered with [{Errors(frames)}], not {answer}");
                Assert.True(run.IsCompleted, $"the connection stayed open after a GOAWAY {where}");
                client.Close(run);
            });
        }
    }
}
