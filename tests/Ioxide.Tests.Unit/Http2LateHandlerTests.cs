using System.Buffers;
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
