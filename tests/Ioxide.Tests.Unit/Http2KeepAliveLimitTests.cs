using System.Runtime.CompilerServices;
using ioxide.http2;
using static Ioxide.Tests.Http2ControlFrameTests;
using static Ioxide.Tests.Http2FlowControlTests;

namespace Ioxide.Tests;

/// <summary>
/// The keep-alive limit (Http2Options.MaxRequestsPerConnection, MaxConnectionAgeMs): once it is reached, one GOAWAY naming
/// 2^31-1, which leaves out no request (RFC 9113 6.8), follows the next answer, and the client closes the connection. The
/// server refuses nothing and closes nothing for it: a client sends requests across the GOAWAY, and each is served.
/// Http2KeepAliveLimitClientTests (E2E) has HttpClient at the other end.
/// </summary>
internal static class Http2KeepAliveLimitTests
{
    private const string LimitGoAway = "GOAWAY 2147483647 0x0";

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_createdMs")]
    private static extern ref long CreatedMs(Http2Connection connection);

    public static void Register(Runner runner)
    {
        runner.Test("h2 keep-alive limit: with MaxRequestsPerConnection 3, the third request draws one GOAWAY(2^31-1) and the two before it none, and those after it are served, with nothing refused and the connection left open", () =>
        {
            var served = new List<int>();
            using StrictClient client = Serve(new Http2Options { MaxRequestsPerConnection = 3 }, served, out Task run);

            client.Feed([.. Open(), .. Get(1), .. Get(3)]);
            Assert.Equal("", Errors(client.Drain()));
            client.Feed(Get(5));
            Assert.Equal(LimitGoAway, Errors(client.Drain()));

            client.Feed([.. Get(7), .. Get(9)]);   // sent before the client had read the GOAWAY
            Assert.Equal("", Errors(client.Drain()));
            Assert.Equal("1, 3, 5, 7, 9", string.Join(", ", served));
            Assert.True(!client.OutputCompleted && !run.IsCompleted, "the server ended a connection its client still has open");
            client.Close(run);
        });

        // A client that fails what is in flight at a GOAWAY loses none, if it has one request at a time.
        foreach (string takes in new[] { "the whole request", "the whole request, answered later", "a writer", "a writer, answered later" })
        {
            string form = takes;
            runner.Test($"h2 keep-alive limit ({form}): the GOAWAY goes out by itself, and behind the answer to the request that reached the limit", () =>
            {
                var gate = new TaskCompletionSource();
                if (!form.EndsWith("later"))
                {
                    gate.SetResult();
                }
                using var client = new StrictClient(new Http2Options { MaxRequestsPerConnection = 1 });
                Task run = form.StartsWith("a writer")
                    ? client.Connection.RunAsync(async (_, writer) =>
                    {
                        await gate.Task;
                        await Answer(writer, 200);
                    })
                    : client.Connection.RunAsync(async _ =>
                    {
                        await gate.Task;
                        return Http2Response.Text("ok");
                    });

                client.Feed([.. Open(), .. Get(1)]);
                List<Frame> frames = client.Drain();
                if (form.EndsWith("later"))
                {
                    Assert.Equal("", Errors(frames));
                    gate.SetResult();
                    frames = client.Drain();
                }
                Assert.Equal(LimitGoAway, Errors(frames));
                Assert.True(frames.FindIndex(f => f.StreamId == 1 && f.EndStream) is int end and >= 0 && end < frames.FindIndex(f => f.Type == 0x7), "the GOAWAY went out ahead of the answer");
                client.Close(run);
            });
        }

        runner.Test("h2 keep-alive limit: the GOAWAY waits for the end of an answer that is larger than the client's window", () =>
        {
            using var client = new StrictClient(new Http2Options { MaxRequestsPerConnection = 1 });
            Task run = client.Connection.RunAsync(_ => new Http2Response { Status = 200, Body = new byte[65_535 + 10] });

            client.Feed([.. Open(), .. Get(1)]);
            Assert.Equal("", Errors(client.Drain()));
            client.Feed([.. WindowUpdate(0, 10), .. WindowUpdate(1, 10)]);
            List<Frame> frames = client.Drain();
            Assert.Equal(LimitGoAway, Errors(frames));
            Assert.True(frames.FindIndex(f => f.StreamId == 1 && f.EndStream) is int end and >= 0 && end < frames.FindIndex(f => f.Type == 0x7), "the GOAWAY went out ahead of the answer's end");
            client.Close(run);
        });

        runner.Test("h2 keep-alive limit: a connection that fails with the request that reaches the limit gets the error's GOAWAY alone", () =>
        {
            var served = new List<int>();
            using StrictClient client = Serve(new Http2Options { MaxRequestsPerConnection = 1 }, served, out Task run);

            client.Feed([.. Open(), .. Get(1), .. Data(0, 1, endStream: false)]);
            Assert.Equal("GOAWAY 1 0x1", Errors(client.Drain()));
            client.Close(run);
        });

        runner.Test("h2 keep-alive limit: a negative limit is none", () =>
        {
            var served = new List<int>();
            using StrictClient client = Serve(new Http2Options { MaxRequestsPerConnection = -1, MaxConnectionAgeMs = -1 }, served, out Task run);

            client.Feed([.. Open(), .. Get(1)]);
            Assert.Equal("", Errors(client.Drain()));
            Assert.Equal("1", string.Join(", ", served));
            client.Close(run);
        });

        // By stream id, so a client can't skip past the limit: nghttp's first request is on stream 13, which counts as seven.
        runner.Test("h2 keep-alive limit: with MaxRequestsPerConnection 5, a client whose first request is on stream 13 draws the GOAWAY with it", () =>
        {
            var served = new List<int>();
            using StrictClient client = Serve(new Http2Options { MaxRequestsPerConnection = 5 }, served, out Task run);

            client.Feed([.. Open(), .. Get(13)]);
            Assert.Equal(LimitGoAway, Errors(client.Drain()));
            Assert.Equal("13", string.Join(", ", served));
            client.Close(run);
        });

        runner.Test("h2 keep-alive limit: a client that answers its GOAWAY with one of its own has its last request answered, and the connection ends as after any client's GOAWAY", () =>
        {
            var gate = new TaskCompletionSource<Http2Response>();
            using var client = new StrictClient(new Http2Options { MaxRequestsPerConnection = 1 });
            Task run = client.Connection.RunAsync(request => request.StreamId == 1 ? new(Http2Response.Text("ok")) : new ValueTask<Http2Response>(gate.Task));

            client.Feed([.. Open(), .. Get(1), .. Get(3)]);
            List<Frame> frames = client.Drain();
            Assert.Equal(LimitGoAway, Errors(frames));
            client.Feed(Http2Wire.GoAwayFrame(0, Http2Wire.NoError));
            frames.AddRange(client.Drain());
            Assert.True(!client.OutputCompleted, "the connection ended with a request still to answer");

            gate.SetResult(Http2Response.Text("answered"));
            frames.AddRange(client.Drain());
            Assert.Equal("answered", System.Text.Encoding.ASCII.GetString(Frame.Body(frames, 3)));
            Assert.Equal($"{LimitGoAway}, GOAWAY 3 0x0", Errors(frames));
            Assert.True(client.OutputCompleted, "the connection did not end its writing once the client's last request was answered");
            client.Close(run);
        });

        runner.Test("h2 keep-alive limit: with MaxConnectionAgeMs, a request on a younger connection draws no GOAWAY, and the first past that age draws it", () =>
        {
            const int AgeMs = 3_600_000;
            var served = new List<int>();
            using StrictClient client = Serve(new Http2Options { MaxConnectionAgeMs = AgeMs }, served, out Task run);

            client.Feed([.. Open(), .. Get(1)]);
            Assert.Equal("", Errors(client.Drain()));

            CreatedMs(client.Connection) -= AgeMs;
            client.Feed(Ping());
            Assert.Equal("", Errors(client.Drain()));   // nothing until a request is answered
            client.Feed([.. Get(3), .. Get(5)]);
            Assert.Equal(LimitGoAway, Errors(client.Drain()));
            Assert.Equal("1, 3, 5", string.Join(", ", served));
            client.Close(run);
        });

        // Node.js 18 resets the requests it had numbered but not sent when it reads the GOAWAY. Taken as a reset on an idle
        // stream, that ended the connection with the answers to all the others.
        runner.Test("h2 keep-alive limit: past it, a reset of a request the client never sent is ignored and the connection serves on; short of it, that is still a connection error, as any other frame there is", () =>
        {
            foreach ((int limit, byte[] frame, string expected, string expectedServed) in new[]
            {
                (1, RstStream(5, Cancel), LimitGoAway, "1, 3"),
                (2, RstStream(5, Cancel), "GOAWAY 1 0x1", "1"),
                (1, WindowUpdate(5, 1), $"{LimitGoAway}, GOAWAY 1 0x1", "1"),
                (1, Data(5, 1, endStream: false), $"{LimitGoAway}, GOAWAY 1 0x1", "1"),
            })
            {
                var served = new List<int>();
                using StrictClient client = Serve(new Http2Options { MaxRequestsPerConnection = limit }, served, out Task run);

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

    private static StrictClient Serve(Http2Options options, List<int> served, out Task run)
    {
        var client = new StrictClient(options);
        run = client.Connection.RunAsync(request =>
        {
            served.Add(request.StreamId);
            return Http2Response.Text("ok");
        });
        return client;
    }
}
