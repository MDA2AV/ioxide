using System.Buffers;
using System.Text;
using ioxide.http2;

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
internal static class Http2PeerGoAwayTests
{
    public static void Register(Runner runner)
    {
        runner.Test("h2 GOAWAY: a request in flight when the client sends GOAWAY(NO_ERROR) is still answered, whole", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1)]);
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
            Assert.True(frames.Any(f => f.StreamId == 1 && f.Type is Http2Wire.Data && (f.Flags & Http2Wire.EndStream) != 0), $"stream 1 never ended: [{shape}]");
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

            client.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1)]);
            List<Frame> frames = client.Drain();
            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            frames.AddRange(client.Drain());

            more.SetResult();
            frames.AddRange(client.Drain());

            Assert.Equal("first, then the rest", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
            Assert.Equal("GOAWAY 1 0x0", Http2Wire.Errors(frames));
            Assert.True(run.IsCompleted, "the connection stayed open once the stream the client waited on had ended");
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
                    "with a body reader" => client.Connection.RunAsync(
                        async (Http2Request _, Http2BodyReader body) => Http2Response.Text($"{await Count(body)} bytes")),
                    _ => client.Connection.RunAsync(async (Http2Request _, Http2BodyReader body, Http2ResponseWriter writer) =>
                    {
                        long count = await Count(body);
                        writer.WriteHeaders(new Http2Response { Status = 200 });
                        writer.Write(Encoding.ASCII.GetBytes($"{count} bytes"));
                        await writer.CompleteAsync();
                    }),
                };

                client.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1, endStream: false), .. Body(1, 1000)]);
                List<Frame> frames = client.Drain();
                client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
                frames.AddRange(client.Drain());

                client.Feed(Body(1, 8192));
                List<Frame> afterGoAway = client.Drain();
                Assert.True(afterGoAway.Any(f => f is { Type: Http2Wire.WindowUpdate, StreamId: 1 }),
                    "the body that arrived after the client's GOAWAY was never credited, so its upload would stall");
                frames.AddRange(afterGoAway);

                client.Feed(Body(1, 464, endStream: true));
                frames.AddRange(client.Drain());

                Assert.Equal("9656 bytes", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
                Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
                Assert.Equal("GOAWAY 1 0x0", Http2Wire.Errors(frames));
                client.Close(run);
            });
        }

        runner.Test("h2 GOAWAY: a second GOAWAY(NO_ERROR), carrying debug data, changes nothing: the request in flight is still answered", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();
            client.Feed(Http2Wire.Frame(Http2Wire.GoAway, 0, 0, [0, 0, 0, 0, 0, 0, 0, 0, .. "shutting down"u8.ToArray()]));
            frames.AddRange(client.Drain());
            Assert.True(!run.IsCompleted, "a second GOAWAY(NO_ERROR) ended the connection with a stream in flight");

            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            Assert.Equal("answered", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
            Assert.Equal("GOAWAY 1 0x0", Http2Wire.Errors(frames));
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: a GOAWAY carrying an error code still ends the connection at once, alone or after a GOAWAY(NO_ERROR)", () =>
        {
            foreach (bool afterGraceful in new[] { false, true })
            {
                using var client = new StrictClient();
                var gate = new TaskCompletionSource<Http2Response>();
                Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

                client.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1)]);
                List<Frame> frames = client.Drain();
                if (afterGraceful)
                {
                    client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
                    frames.AddRange(client.Drain());
                    Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with a stream in flight");
                }

                // The client has hit a connection error and closes the connection after it (RFC 9113 5.4.1).
                client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.InternalError));
                frames.AddRange(client.Drain());
                Assert.True(run.Wait(5_000), $"GOAWAY(INTERNAL_ERROR){(afterGraceful ? " after GOAWAY(NO_ERROR)" : "")} left the connection open for the stream in flight");

                gate.SetResult(Http2Response.Text("answered"));
                frames.AddRange(client.Drain());
                Assert.True(!frames.Any(f => f.StreamId == 1),
                    $"stream 1 was answered after the client's GOAWAY(INTERNAL_ERROR): [{Http2Wire.Shape(frames, 1)}]");
                Assert.Equal("", Http2Wire.Errors(frames));   // nothing to tell a client that has ended the connection itself
                client.Close(run);
            }
        });

        runner.Test("h2 GOAWAY: streams the client opens after its GOAWAY are refused with REFUSED_STREAM, their blocks decoded to keep HPACK in step, and the one in flight is still answered", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            var dispatched = new List<int>();
            Task run = client.Connection.RunAsync(request =>
            {
                dispatched.Add(request.StreamId);
                return new ValueTask<Http2Response>(gate.Task);
            });

            client.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1)]);
            List<Frame> frames = client.Drain();

            // Stream 3's block adds x-a: b to the dynamic table, and stream 5's names it by its index, 62: a
            // refusal that skipped decoding 3 would fail 5, and the connection with it.
            client.Feed([
                .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError),
                .. Http2Wire.Frame(Http2Wire.Headers, Http2Wire.EndHeaders | Http2Wire.EndStream, 3,
                    [.. Http2Wire.GetBlock, 0x40, 3, .. "x-a"u8.ToArray(), 1, (byte)'b']),
                .. Http2Wire.Frame(Http2Wire.Headers, Http2Wire.EndHeaders | Http2Wire.EndStream, 5, [.. Http2Wire.GetBlock, 0xbe]),
            ]);
            frames.AddRange(client.Drain());
            Assert.Equal("RST_STREAM 3 0x7, RST_STREAM 5 0x7", Http2Wire.Errors(frames));

            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            Assert.Equal("1", string.Join(", ", dispatched));
            Assert.Equal("answered", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.Equal("RST_STREAM 3 0x7, RST_STREAM 5 0x7, GOAWAY 5 0x0", Http2Wire.Errors(frames));
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: the connection closes, with a GOAWAY(NO_ERROR) of its own, once the last stream in flight at the client's GOAWAY is answered, and at once when none is", () =>
        {
            // One gate per handler, so each resumes inline on this thread as it is released.
            var gates = new Dictionary<int, TaskCompletionSource<Http2Response>> { [1] = new(), [3] = new() };
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(request => new ValueTask<Http2Response>(gates[request.StreamId].Task));

            client.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1), .. Http2Wire.Get(3), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();

            gates[1].SetResult(Http2Response.Text("one"));
            frames.AddRange(client.Drain());
            Assert.True(!run.IsCompleted && Http2Wire.Errors(frames) == "",
                $"the connection closed with stream 3 still in flight: [{Http2Wire.Errors(frames)}]");

            gates[3].SetResult(Http2Response.Text("three"));
            frames.AddRange(client.Drain());
            Assert.Equal("one", Encoding.ASCII.GetString(Frame.Body(frames, 1)));
            Assert.Equal("three", Encoding.ASCII.GetString(Frame.Body(frames, 3)));
            Assert.True(frames[^1].Type == Http2Wire.GoAway, $"the GOAWAY did not come last: [{Http2Wire.Shape(frames, 3)}] then [{Http2Wire.Errors(frames)}]");
            Assert.Equal("GOAWAY 3 0x0", Http2Wire.Errors(frames));
            Assert.True(run.IsCompleted, "the connection stayed open once the last stream the client waited on was answered");
            client.Close(run);

            // Nothing in flight, as when nghttp ends a session: the GOAWAY is answered, and the connection closes.
            using var idle = new StrictClient();
            Task idleRun = idle.Connection.RunAsync(_ => Http2Response.Text("answered"));
            idle.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1)]);
            List<Frame> idleFrames = idle.Drain();
            idle.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            idleFrames.AddRange(idle.Drain());
            Assert.Equal("GOAWAY 1 0x0", Http2Wire.Errors(idleFrames));
            Assert.True(idleRun.IsCompleted, "the connection stayed open after a GOAWAY that found no stream in flight");
            idle.Close(idleRun);
        });

        runner.Test("h2 GOAWAY: a client that resets the last of its streams after its GOAWAY has the connection closed then, though the handler still runs", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();
            Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with a stream in flight");

            client.Feed(Http2Wire.Reset(1, Http2Wire.Cancel));
            frames.AddRange(client.Drain());
            Assert.Equal("GOAWAY 1 0x0", Http2Wire.Errors(frames));
            Assert.True(run.IsCompleted, "the connection stayed open after the client had reset the last stream it waited on");

            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            Assert.True(!frames.Any(f => f.StreamId == 1), $"frames went out on stream 1 after the client had reset it: [{Http2Wire.Shape(frames, 1)}]");
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: an answer waiting on flow-control credit at the client's GOAWAY goes out whole once credited, and then the connection closes", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(_ => new Http2Response { Status = 200, Body = new byte[64 * 1024] });

            client.Feed([.. Http2Wire.Open((Http2Wire.InitialWindowSize, 16384)), .. Http2Wire.Credit(0, 1 << 20), .. Http2Wire.Get(1)]);
            List<Frame> frames = client.Drain();
            Assert.Equal(16384, Frame.Body(frames, 1).Length);   // one stream window, and the rest waits on credit

            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            frames.AddRange(client.Drain());
            Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with an answer still waiting on credit");

            // The rest is past the writer's coalesce limit, so it goes out on a flush of its own and ends after this pass.
            client.Feed(Http2Wire.Credit(1, 1 << 20));
            frames.AddRange(client.Drain());
            Assert.Equal(64 * 1024, Frame.Body(frames, 1).Length);
            Assert.True(frames.Last(f => f.StreamId == 1).EndStream, $"stream 1 never ended: [{Http2Wire.Shape(frames, 1)}]");
            Assert.Equal("GOAWAY 1 0x0", Http2Wire.Errors(frames));
            Assert.True(run.IsCompleted, "the connection stayed open once the answer the client waited on had gone out");
            client.Close(run);
        });

        runner.Test("h2 GOAWAY: the connection still ends when the client closes it before the streams in flight at its GOAWAY are answered", () =>
        {
            using var client = new StrictClient();
            var gate = new TaskCompletionSource<Http2Response>();
            Task run = client.Connection.RunAsync(_ => new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Http2Wire.Open(), .. Http2Wire.Get(1), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
            List<Frame> frames = client.Drain();
            Assert.True(!run.IsCompleted, "GOAWAY(NO_ERROR) ended the connection with a stream in flight");

            client.Close(run);   // the end of its input, and the run has to end with it
            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            Assert.True(!frames.Any(f => f.StreamId == 1), $"stream 1 was answered after the client had closed the connection: [{Http2Wire.Shape(frames, 1)}]");
        });

        runner.Test("h2 GOAWAY: a GOAWAY on a stream, or too short for its error code, is a connection error", () =>
        {
            foreach ((string what, byte[] goAway, string expected) in new[]
            {
                ("on stream 1", Http2Wire.Frame(Http2Wire.GoAway, 0, 1, new byte[8]), "GOAWAY 0 0x1"),   // PROTOCOL_ERROR
                ("of four bytes", Http2Wire.Frame(Http2Wire.GoAway, 0, 0, new byte[4]), "GOAWAY 0 0x6"),  // FRAME_SIZE_ERROR
            })
            {
                using var client = new StrictClient();
                Task run = client.Connection.RunAsync(_ => Http2Response.Text("answered"));

                client.Feed([.. Http2Wire.Open(), .. goAway]);
                List<Frame> frames = client.Drain();
                Assert.True(Http2Wire.Errors(frames) == expected, $"a GOAWAY {what} was answered with [{Http2Wire.Errors(frames)}], not {expected}");
                Assert.True(run.IsCompleted, $"the connection stayed open after a GOAWAY {what}");
                client.Close(run);
            }
        });
    }

    private static byte[] Body(int streamId, int length, bool endStream = false)
        => Http2Wire.Frame(Http2Wire.Data, endStream ? Http2Wire.EndStream : (byte)0, streamId, new byte[length]);

    private static async ValueTask<long> Count(Http2BodyReader body)
    {
        long total = 0;
        for (ReadOnlyMemory<byte> chunk = await body.ReadAsync(); !chunk.IsEmpty; chunk = await body.ReadAsync())
        {
            total += chunk.Length;
        }
        return total;
    }
}
