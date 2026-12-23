using System.Buffers;
using ioxide.http2;
using static Ioxide.Tests.Http2ControlFrameTests;
using static Ioxide.Tests.Http2FlowControlTests;

namespace Ioxide.Tests;

/// <summary>
/// Http2Connection.SendGoAway: one GOAWAY naming 2^31-1, which leaves out no request (RFC 9113 6.8). The server refuses
/// nothing and closes nothing for it: a client sends requests across the GOAWAY, and each is served. SendGoAwayClientTests
/// (E2E) has real clients at the other end.
/// </summary>
internal static class Http2SendGoAwayTests
{
    private const string Asked = "GOAWAY 2147483647 0x0";

    public static void Register(Runner runner)
    {
        runner.Test("h2 SendGoAway: called after every answer from the third on, it sends one GOAWAY(2^31-1), behind that answer; what the client sends after it is served, nothing is refused, and the connection stays open", () =>
        {
            var served = new List<int>();
            using StrictClient client = Serve(askFrom: 5, served, out Task run);

            client.Feed([.. Open(), .. Get(1), .. Get(3)]);
            Assert.Equal("", Errors(client.Drain()));
            client.Feed(Get(5));
            AssertAskedBehind(5, client.Drain());

            client.Feed([.. Get(7), .. Get(9)]);   // sent before the client had read the GOAWAY
            Assert.Equal("", Errors(client.Drain()));
            Assert.Equal("1, 3, 5, 7, 9", string.Join(", ", served));
            Assert.True(!client.OutputCompleted && !run.IsCompleted, "the server ended a connection its client still has open");
            client.Close(run);
        });

        runner.Test("h2 SendGoAway: after CompleteAsync, the GOAWAY is behind the end of an answer larger than the client's window", () =>
        {
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (_, writer) =>
            {
                writer.WriteHeaders(new Http2Response { Status = 200 });
                writer.Write(new byte[65_535 + 10]);
                await writer.CompleteAsync();
                client.Connection.SendGoAway();
            });

            client.Feed([.. Open(), .. Get(1)]);
            Assert.Equal("", Errors(client.Drain()));
            client.Feed([.. WindowUpdate(0, 10), .. WindowUpdate(1, 10)]);
            AssertAskedBehind(1, client.Drain());
            client.Close(run);
        });

        runner.Test("h2 SendGoAway: called between requests, as from a timer, or while a flush is in flight, the GOAWAY goes out by itself", () =>
        {
            foreach (bool flushing in new[] { false, true })
            {
                using StrictClient client = Serve(askFrom: int.MaxValue, [], out Task run);
                client.Feed([.. Open(), .. Get(1)]);
                List<Frame> before = flushing ? Frame.Walk(client.ReleaseFlush()) : client.Drain();   // the server's SETTINGS, or the answer too
                Assert.True(client.PendingFlushes > 0 == flushing && !before.Any(f => f.Type == Http2Wire.GoAway), "control: the flush the call was to meet");

                client.Connection.SendGoAway();
                Assert.Equal(Asked, Errors(client.Drain()));
                client.Close(run);
            }
        });

        runner.Test("h2 SendGoAway: a client that answers it with a GOAWAY of its own has its last request answered, and the connection ends as after any client's GOAWAY", () =>
        {
            var gate = new TaskCompletionSource();
            using var client = new StrictClient();
            Task run = client.Connection.RunAsync(async (request, writer) =>
            {
                if (request.StreamId == 3)
                {
                    await gate.Task;
                }
                await Answer(writer, 200);
                client.Connection.SendGoAway();
            });

            client.Feed([.. Open(), .. Get(1), .. Get(3)]);
            List<Frame> frames = client.Drain();
            Assert.Equal(Asked, Errors(frames));
            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            frames.AddRange(client.Drain());
            Assert.True(!client.OutputCompleted, "the connection ended with a request still to answer");

            gate.SetResult();
            frames.AddRange(client.Drain());
            Assert.True(frames.Any(f => f.StreamId == 3 && f.EndStream), "the client's last request was not answered");
            Assert.Equal($"{Asked}, GOAWAY 3 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once the client's last request was answered");
            client.Close(run);
        });

        runner.Test("h2 SendGoAway: nothing is sent to a client that is leaving, on a connection that has failed, or after the end", () =>
        {
            var gate = new TaskCompletionSource();
            using (var leaving = new StrictClient())
            {
                Task run = leaving.Connection.RunAsync(async (_, writer) =>
                {
                    await gate.Task;
                    await Answer(writer, 200);
                });
                leaving.Feed([.. Open(), .. Get(1), .. Http2Wire.GoAwayFrame(0, Http2Wire.NoError)]);
                List<Frame> frames = leaving.Drain();
                leaving.Connection.SendGoAway();
                frames.AddRange(leaving.Drain());
                gate.SetResult();
                frames.AddRange(leaving.Drain());
                Assert.Equal("GOAWAY 1 0x0", Errors(frames));   // the one the connection ends with
                leaving.Close(run);
            }

            using StrictClient failed = Serve(askFrom: int.MaxValue, [], out Task ended);
            failed.Feed([.. Open(), .. Get(1), .. Data(0, 1, endStream: false)]);
            failed.ReleaseFlush();   // the server's SETTINGS: now it has read the frames, and its GOAWAY is on its way
            failed.Connection.SendGoAway();
            Assert.Equal("GOAWAY 1 0x1", Errors(failed.Drain()));
            failed.Close(ended);
            failed.Connection.SendGoAway();
            Assert.Equal(0, failed.PendingFlushes);
        });

        // Node.js 18 resets the requests it had numbered but not sent when it reads a GOAWAY. Taken as a reset on an idle
        // stream, that ended the connection with the answers to all the others.
        runner.Test("h2 SendGoAway: behind it, a reset of a request the client never sent is ignored and the connection serves on; without it, that is still a connection error, as any other frame there is", () =>
        {
            foreach ((bool asked, byte[] frame, string expected, string expectedServed) in new[]
            {
                (true, RstStream(5, Cancel), Asked, "1, 3"),
                (false, RstStream(5, Cancel), "GOAWAY 1 0x1", "1"),
                (true, WindowUpdate(5, 1), $"{Asked}, GOAWAY 1 0x1", "1"),
                (true, Data(5, 1, endStream: false), $"{Asked}, GOAWAY 1 0x1", "1"),
            })
            {
                var served = new List<int>();
                using StrictClient client = Serve(askFrom: asked ? 1 : int.MaxValue, served, out Task run);

                client.Feed([.. Open(), .. Get(1)]);
                List<Frame> frames = client.Drain();
                client.Feed([.. frame, .. Get(3)]);
                frames.AddRange(client.Drain());
                client.Close(run);

                Assert.Equal(expected, Errors(frames));
                Assert.Equal(expectedServed, string.Join(", ", served));
            }
        });
    }

    // Answers each request, and calls SendGoAway after every answer from the given stream on.
    private static StrictClient Serve(int askFrom, List<int> served, out Task run)
    {
        var client = new StrictClient();
        run = client.Connection.RunAsync(async (request, writer) =>
        {
            served.Add(request.StreamId);
            await Answer(writer, 200);
            if (request.StreamId >= askFrom)
            {
                client.Connection.SendGoAway();
            }
        });
        return client;
    }

    private static void AssertAskedBehind(int streamId, List<Frame> frames)
    {
        Assert.Equal(Asked, Errors(frames));
        int end = frames.FindIndex(f => f.StreamId == streamId && f.EndStream);
        Assert.True(end >= 0 && end < frames.FindIndex(f => f.Type == Http2Wire.GoAway), "the GOAWAY went out ahead of the answer's end");
    }
}
