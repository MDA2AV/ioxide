using System.Buffers;
using System.Diagnostics;
using System.Text;
using ioxide.http2;
using static Ioxide.Tests.Http2ControlFrameTests;
using static Ioxide.Tests.Http2FlowControlTests;

namespace Ioxide.Tests;

/// <summary>
/// A handler that goes on after its answer has ended. Once both sides have ended its stream the client may open another in
/// its place (RFC 9113 5.1.2), so the stream stops counting toward MaxConcurrentStreams, whichever side ended it last. The
/// request stays the handler's until it returns. Http2LateHandlerClientTests (E2E) has HttpClient at the other end.
/// </summary>
internal static class Http2LateHandlerTests
{
    private static readonly Http2Options OneStream = new() { MaxConcurrentStreams = 1 };

    public static void Register(Runner runner)
    {
        foreach (bool withReader in new[] { false, true })
        {
            bool reader = withReader;
            runner.Test($"h2 late handler ({(reader ? "a body reader and a writer" : "a writer")}): with MaxConcurrentStreams 1, the next request is served while the handler before it, whose answer has ended, goes on, and that one's return sends nothing", () =>
            {
                var late = new TaskCompletionSource();
                var served = new List<int>();
                using var client = new StrictClient(OneStream);
                async ValueTask Handle(Http2Request request, Http2ResponseWriter writer)
                {
                    served.Add(request.StreamId);
                    await Answer(writer, 200);
                    if (request.StreamId == 1)
                    {
                        await late.Task;
                    }
                }
                Task run = reader
                    ? client.Connection.RunAsync((request, _, writer) => Handle(request, writer))
                    : client.Connection.RunAsync(Handle);

                client.Feed([.. Open(), .. Get(1)]);
                Assert.True(client.Drain().Any(f => f.StreamId == 1 && f.EndStream), "stream 1's answer never ended");
                client.Feed(Get(3));
                Assert.Equal("", Errors(client.Drain()));
                Assert.Equal("1, 3", string.Join(", ", served));

                late.SetResult();
                Assert.Equal(0, client.Drain().Count);
                client.Close(run);
            });

            runner.Test($"h2 late handler ({(reader ? "a body reader and a writer" : "a writer")}): with MaxConcurrentStreams 1 and two handlers going on, the next request waits, is not refused, and is served once one of them returns", () =>
            {
                var late = new Dictionary<int, TaskCompletionSource> { [1] = new(), [3] = new() };
                var served = new List<int>();
                using var client = new StrictClient(OneStream);
                async ValueTask Handle(Http2Request request, Http2ResponseWriter writer)
                {
                    served.Add(request.StreamId);
                    await Answer(writer, 200);
                    if (late.TryGetValue(request.StreamId, out TaskCompletionSource? goesOn))
                    {
                        await goesOn.Task;
                    }
                }
                Task run = reader
                    ? client.Connection.RunAsync((request, _, writer) => Handle(request, writer))
                    : client.Connection.RunAsync(Handle);

                client.Feed([.. Open(), .. Get(1)]);
                client.Drain();
                client.Feed(Get(3));
                client.Drain();
                client.Feed(Get(5));
                Assert.Equal(0, client.Drain().Count);
                Assert.Equal("1, 3", string.Join(", ", served));

                late[3].SetResult();
                List<Frame> frames = client.Drain();
                Assert.Equal("", Errors(frames));
                Assert.True(frames.Any(f => f.StreamId == 5 && f.EndStream), "stream 5 was not served once a handler had returned");
                Assert.Equal("1, 3, 5", string.Join(", ", served));

                late[1].SetResult();
                client.Feed(Get(7));
                Assert.True(client.Drain().Any(f => f.StreamId == 7 && f.EndStream), "stream 7 was not served");
                client.Close(run);
            });
        }

        // Stream 1's handler returns inside a read pass, where an answer waits for no write of its own. So each request that
        // waited is answered and done at once, and all of them follow from that one return.
        runner.Test("h2 late handler: requests that wait for a handler count as open, and one return serves all of them in their order, an upload with the body that came meanwhile", () =>
        {
            const int Limit = 200;
            var others = new TaskCompletionSource();
            var served = new List<int>();
            var depths = new List<int>();
            long read = 0;
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = Limit });
            Task run = client.Connection.RunAsync(async (request, body, writer) =>
            {
                served.Add(request.StreamId);
                await Answer(writer, 200);
                if (request.StreamId is > 1 and < 4 * Limit)
                {
                    await others.Task;
                    return;
                }
                depths.Add(new StackTrace().FrameCount);
                var tally = new Tally();
                await ReadAll(body, tally);
                read += tally.Bytes;
            });

            client.Feed([.. Open(), .. Post(1)]);
            Assert.Equal("", Errors(client.Drain()));
            int stream = 3;
            for (; stream < 4 * Limit; stream += 2)
            {
                client.Feed(Get(stream));
                Assert.Equal("", Errors(client.Drain()));
            }
            Assert.Equal(2 * Limit, served.Count);
            served.Clear();
            depths.Clear();

            const int Waiting = Limit - 1;   // stream 1 is still open too
            int first = stream;
            for (; stream < first + 2 * Waiting; stream += 2)
            {
                client.Feed([.. Post(stream), .. Data(stream, 1000, endStream: true)]);
            }
            Assert.Equal(0, client.Drain().Count);
            client.Feed(Get(stream));
            Assert.Equal($"RST_STREAM {stream} 0x7", Errors(client.Drain()));
            Assert.Equal(0, served.Count);

            client.Feed(Data(1, 1000, endStream: true));
            Assert.Equal("", Errors(client.Drain()));
            Assert.True(served.SequenceEqual(Enumerable.Range(0, Waiting).Select(i => first + 2 * i)), $"served {served.Count} of {Waiting}, or out of order");
            Assert.Equal(1000L * (1 + Waiting), read);
            Assert.True(depths[^1] == depths[0], $"the last ran {depths[^1] - depths[0]} frames deeper than the first: each inside the one before");
            client.Close(run);
        });

        runner.Test("h2 late handler: a request still waiting for a handler when the client closes is never served", () =>
        {
            var late = new TaskCompletionSource();
            var served = new List<int>();
            using var client = new StrictClient(OneStream);
            Task run = client.Connection.RunAsync(async (request, _, writer) =>
            {
                served.Add(request.StreamId);
                await Answer(writer, 200);
                await late.Task;
            });

            client.Feed(Open());
            for (int stream = 1; stream <= 5; stream += 2)
            {
                client.Feed(Get(stream));
                client.Drain();
            }
            client.Close(run);
            late.SetResult();
            Assert.Equal("1, 3", string.Join(", ", served));
        });

        // An END_STREAM that rides on the answer's last DATA, and one sent once the read pass is over.
        foreach (bool withBody in new[] { true, false })
        {
            bool body = withBody;
            runner.Test($"h2 late handler: an answer {(body ? "with a body" : "that waited first")} takes its stream off the count too", () =>
            {
                var gate = new TaskCompletionSource();
                var late = new TaskCompletionSource();
                using var client = new StrictClient(OneStream);
                Task run = client.Connection.RunAsync(async (request, _, writer) =>
                {
                    if (!body && request.StreamId == 1)
                    {
                        await gate.Task;
                    }
                    writer.WriteHeaders(new Http2Response { Status = 200 });
                    if (body)
                    {
                        writer.Write("ok"u8);
                    }
                    await writer.CompleteAsync();
                    if (request.StreamId == 1)
                    {
                        await late.Task;
                    }
                });

                client.Feed([.. Open(), .. Get(1)]);
                List<Frame> frames = client.Drain();
                gate.SetResult();
                frames.AddRange(client.Drain());
                Assert.True(frames.Any(f => f.StreamId == 1 && f.EndStream && f.Length == (body ? 2 : 0)), "stream 1's answer did not end as the test needs");
                client.Feed(Get(3));
                Assert.Equal("", Errors(client.Drain()));

                late.SetResult();
                client.Close(run);
            });
        }

        // Answered first, ended by the client after: until then the client has it open too.
        foreach (string lastOf in new[] { "DATA", "trailers" })
        {
            string end = lastOf;
            runner.Test($"h2 late handler: an upload answered early counts until its {end} end it, and from there the next request is served, with the handler still going on", () =>
            {
                var late = new TaskCompletionSource();
                var served = new List<int>();
                using var client = new StrictClient(OneStream);
                Task run = client.Connection.RunAsync(async (request, _, writer) =>
                {
                    served.Add(request.StreamId);
                    await Answer(writer, 202);
                    if (request.StreamId == 1)
                    {
                        await late.Task;
                    }
                });

                client.Feed([.. Open(), .. Post(1), .. Data(1, 100, endStream: false)]);
                client.Drain();
                client.Feed(Get(3));
                Assert.Equal("RST_STREAM 3 0x7", Errors(client.Drain()));

                client.Feed([.. end == "DATA" ? Data(1, 100, endStream: true) : Trailers(1), .. Get(5)]);
                Assert.Equal("", Errors(client.Drain()));
                Assert.Equal("1, 5", string.Join(", ", served));

                late.SetResult();
                Assert.Equal(0, client.Drain().Count);
                client.Close(run);
            });
        }

        // Stream 3 is served on the request object stream 1 used, whose answer had ended.
        runner.Test("h2 late handler: a request whose answer has begun and not ended counts, after one that was answered", () =>
        {
            var gate = new TaskCompletionSource();
            using var client = new StrictClient(OneStream);
            Task run = client.Connection.RunAsync(async (request, _, writer) =>
            {
                if (request.StreamId == 3)
                {
                    writer.WriteHeaders(new Http2Response { Status = 200 });
                    "begun"u8.CopyTo(writer.GetSpan(5));
                    writer.Advance(5);
                    await writer.FlushAsync();
                    await gate.Task;
                    await writer.CompleteAsync();
                    return;
                }
                await Answer(writer, 200);
            });

            client.Feed([.. Open(), .. Get(1)]);
            client.Drain();
            client.Feed(Get(3));
            Assert.True(client.Drain().Any(f => f.StreamId == 3 && f.Type == 0x0 && !f.EndStream), "stream 3's answer never began");
            client.Feed(Get(5));
            Assert.Equal("RST_STREAM 5 0x7", Errors(client.Drain()));

            gate.SetResult();
            client.Drain();
            client.Feed(Get(7));
            List<Frame> frames = client.Drain();
            Assert.Equal("", Errors(frames));
            Assert.True(frames.Any(f => f.StreamId == 7 && f.EndStream), "stream 7, opened once stream 3 was answered, was not served");
            client.Close(run);
        });

        // Taken off the count, its stream is no longer aborted with the connection either: the body it was sent is whole.
        foreach (bool closes in new[] { false, true })
        {
            bool gone = closes;
            runner.Test($"h2 late handler: its request, and a body that had arrived whole, are still its own after later streams and the client's {(gone ? "close" : "reset")}", () =>
            {
                var late = new TaskCompletionSource();
                string seen = "nothing";
                using var client = new StrictClient();
                Task run = client.Connection.RunAsync(async (request, body, writer) =>
                {
                    await Answer(writer, 202);
                    if (request.StreamId == 1)
                    {
                        await late.Task;
                        var read = new Tally();
                        await ReadAll(body, read);
                        seen = $"{Encoding.ASCII.GetString(request.Path.Span)}, {read.Bytes} bytes";
                    }
                });

                client.Feed([.. Open(), .. PostTo("/first", 1), .. Data(1, 1000, endStream: true)]);
                for (int stream = 3; stream <= 9; stream += 2)
                {
                    client.Feed([.. PostTo("/later", stream), .. Data(stream, 500, endStream: true)]);
                }
                Assert.Equal("", Errors(client.Drain()));

                if (gone)
                {
                    client.Close(run);
                }
                else
                {
                    client.Feed(RstStream(1, Cancel));
                }
                late.SetResult();
                Assert.Equal("/first, 1000 bytes", seen);

                if (!gone)
                {
                    client.Close(run);
                }
            });
        }

        runner.Test("h2 late handler: what a handler writes once its answer has ended is not sent, and its flush says so", () =>
        {
            bool? gone = null;
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, writer) =>
            {
                await Answer(writer, 200);
                writer.Write("more"u8);
                gone = (await writer.FlushAsync()).IsCompleted;
            });

            client.Feed([.. Open(), .. Get(1)]);
            List<Frame> stream = client.Drain().Where(f => f.StreamId == 1).ToList();
            Assert.True(stream.FindIndex(f => f.EndStream) == stream.Count - 1, $"after END_STREAM the client was sent {Frame.Body(stream, 1).Length} bytes more");
            Assert.True(gone == true, "the flush did not report the stream gone");
            client.Close(run);
        });

        // The answer's window is as large as one gets, and the client credits the answer's bytes once it has read them.
        runner.Test("h2 late handler: a client with the largest window credits an answer that ended before its upload, and the upload goes on to its end", () =>
        {
            var read = new Tally();
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, body, writer) =>
            {
                writer.WriteHeaders(new Http2Response { Status = 202 });
                writer.Write("taken"u8);
                await writer.CompleteAsync();
                await ReadAll(body, read);
            });

            client.Feed([.. Open((InitialWindowSize, int.MaxValue)), .. Post(1), .. Data(1, 100, endStream: false)]);
            client.Drain();
            client.Feed([.. WindowUpdate(1, 5), .. Data(1, 100, endStream: true)]);
            Assert.Equal("", Errors(client.Drain()));
            Assert.Equal(200L, read.Bytes);
            client.Close(run);
        });

        runner.Test("h2 late handler: a reset asked for while the answer's end waits for its flush sends nothing, and the request body goes on", () =>
        {
            Http2ResponseWriter? held = null;
            var answer = new TaskCompletionSource();
            var read = new Tally();
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, body, writer) =>
            {
                held = writer;
                await answer.Task;
                await Answer(writer, 202);
                await ReadAll(body, read);
            });

            client.Drain();
            client.Feed([.. Open(), .. Post(1)]);
            client.Drain();
            client.Feed(Ping());   // the flush of its answer is in flight, so the handler's own waits
            answer.SetResult();
            Assert.True(held!.ResetStreamAsync(Http2ErrorCode.Cancel).IsCompletedSuccessfully, "the reset did not complete");
            client.Feed(Data(1, 100, endStream: true));
            List<Frame> frames = client.Drain();
            Assert.Equal("", Errors(frames));
            Assert.True(frames.Any(f => f.StreamId == 1 && f.EndStream), "stream 1's answer never ended");
            Assert.Equal(100L, read.Bytes);
            client.Close(run);
        });

        foreach (bool inPass in new[] { true, false })
        {
            bool pass = inPass;
            runner.Test($"h2 late handler: after the client's GOAWAY the connection closes behind the last answer, written {(pass ? "inside" : "outside")} a read pass, without waiting for its handler", () =>
            {
                var answer = new TaskCompletionSource();
                var late = new TaskCompletionSource();
                using var client = new StrictClient();
                Task run = client.Connection.RunAsync(async (_, writer) =>
                {
                    await answer.Task;
                    await Answer(writer, 200);
                    await late.Task;
                });

                if (pass)
                {
                    answer.SetResult();
                }
                client.Feed([.. Open(), .. Get(1), .. FrameBytes(0x7, 0, 0, new byte[8])]);
                List<Frame> frames = client.Drain();
                if (!pass)
                {
                    answer.SetResult();
                    frames.AddRange(client.Drain());
                }
                Assert.True(frames.Any(f => f.StreamId == 1 && f.EndStream), "stream 1 was not answered");
                Assert.Equal("GOAWAY 1 0x0", Errors(frames));
                Assert.True(client.OutputCompleted, "the connection waits for the handler");
                late.SetResult();
                client.Close(run);
            });
        }

        runner.Test("h2 late handler: DATA after both sides ended the stream is a connection error of type STREAM_CLOSED, though the handler goes on", () =>
        {
            var late = new TaskCompletionSource();
            using var client = new StrictClient(OneStream);
            Task run = client.Connection.RunAsync(async (request, _, writer) =>
            {
                await Answer(writer, 200);
                if (request.StreamId == 1)
                {
                    await late.Task;
                }
            });

            client.Feed([.. Open(), .. Get(1)]);
            client.Drain();
            client.Feed(Data(1, 1, endStream: false));
            Assert.Equal("GOAWAY 1 0x5", Errors(client.Drain()));
            Assert.True(run.Wait(5_000), "the connection served on");
            late.SetResult();
        });
    }

    // :method POST, :scheme http, and :path as a literal with its static name.
    private static byte[] PostTo(string path, int streamId)
        => FrameBytes(0x1, 0x4, streamId, [0x83, 0x86, 0x04, (byte)path.Length, .. Encoding.ASCII.GetBytes(path)]);

    // 0x90 is static 16, accept-encoding: gzip, deflate - a regular field, as trailers carry.
    private static byte[] Trailers(int streamId) => FrameBytes(0x1, 0x5, streamId, [0x90]);
}
