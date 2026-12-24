using System.Buffers;
using System.Text;
using ioxide.http2;
using static Ioxide.Tests.Http2ControlFrameTests;
using static Ioxide.Tests.Http2FlowControlTests;

namespace Ioxide.Tests;

/// <summary>
/// What MaxConcurrentStreams holds a client to, whatever the handler takes: that many streams open, a request being handled
/// and an answer waiting for credit among them; twice that many open or still handled after their reset; and twice that many
/// opened during one flush, as nothing they are answered has left yet.
/// </summary>
internal static class Http2StreamLimitTests
{
    private static readonly string[] Forms = ["the whole request", "a writer", "a body reader", "a body reader and a writer"];

    public static void Register(Runner runner)
    {
        foreach (string handlerTakes in Forms)
        {
            string form = handlerTakes;
            RegisterHandled(runner, form);
            RegisterReset(runner, form);
            RegisterDuringFlush(runner, form);
            if (!form.EndsWith("writer"))
            {
                RegisterWaitingForCredit(runner, form);
            }
        }
    }

    private static void RegisterHandled(Runner runner, string form)
    {
        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 2, a third request is refused while two are handled, and one is served once one of them is answered", () =>
        {
            var handlers = new HeldHandlers();
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 2 });
            Task run = handlers.Serve(client, form);
            client.Drain();

            client.Feed([.. Open(), .. Get(1), .. Get(3)]);
            client.Feed(Get(5));
            Assert.Equal("RST_STREAM 5 0x7", Errors(client.Drain()));

            handlers.LetAnswer(1);
            client.Drain();
            client.Feed(Get(7));
            Assert.Equal("", Errors(client.Drain()));
            Assert.Equal("1, 3, 7", handlers.Started);
            client.Close(run);
        });

        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 2, a third request is refused while one is handled and another still arrives", () =>
        {
            var handlers = new HeldHandlers();
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 2 });
            Task run = handlers.Serve(client, form);
            client.Drain();

            client.Feed([.. Open(), .. Get(1), .. Post(3)]);
            client.Feed(Get(5));
            Assert.Equal("RST_STREAM 5 0x7", Errors(client.Drain()));

            client.Feed(Data(3, 1, endStream: true));
            handlers.LetAnswer(1);
            client.Feed(Get(7));
            Assert.Equal("", Errors(client.Drain()));
            Assert.Equal("1, 3, 7", handlers.Started);
            client.Close(run);
        });
    }

    private static void RegisterReset(Runner runner, string form)
    {
        // As a browser that leaves a page with every request on it unanswered, for one that asks for as many.
        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 2, a client that resets both its requests has two more served at once, and resetting those holds off the next until a handler returns", () =>
        {
            var handlers = new HeldHandlers();
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 2 });
            Task run = handlers.Serve(client, form);
            client.Drain();

            client.Feed([.. Open(), .. Get(1), .. Get(3)]);
            client.Feed([.. RstStream(1, Cancel), .. RstStream(3, Cancel), .. Get(5), .. Get(7)]);
            Assert.Equal("", Errors(client.Drain()));
            Assert.Equal("1, 3, 5, 7", handlers.Started);

            client.Feed([.. RstStream(5, Cancel), .. RstStream(7, Cancel)]);
            client.Feed(Get(9));
            Assert.Equal("RST_STREAM 9 0x7", Errors(client.Drain()));

            handlers.LetAnswer(1);
            client.Feed(Get(11));
            Assert.Equal("", Errors(client.Drain()));
            Assert.Equal("1, 3, 5, 7, 11", handlers.Started);
            client.Close(run);
        });

        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 2, three handlers whose streams the client reset leave room for one request", () =>
        {
            var handlers = new HeldHandlers();
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 2 });
            Task run = handlers.Serve(client, form);
            client.Drain();

            client.Feed([.. Open(), .. Get(1), .. Get(3)]);
            client.Feed([.. RstStream(1, Cancel), .. RstStream(3, Cancel), .. Get(5), .. RstStream(5, Cancel)]);
            client.Feed([.. Get(7), .. Get(9)]);
            Assert.Equal("RST_STREAM 9 0x7", Errors(client.Drain()));
            Assert.Equal("1, 3, 5, 7", handlers.Started);
            client.Close(run);
        });

        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 1, a client that resets each request, its handler returning before the next, is never refused", () =>
        {
            var handlers = new HeldHandlers();
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 1 });
            Task run = handlers.Serve(client, form);
            client.Drain();

            client.Feed(Open());
            client.Drain();
            for (int stream = 1; stream <= 19; stream += 2)
            {
                client.Feed(Get(stream));
                client.Feed(RstStream(stream, Cancel));
                handlers.LetAnswer(stream);
                Assert.Equal(0, client.PendingFlushes);
            }
            Assert.Equal(10, handlers.Count);
            client.Close(run);
        });

        // Each is the client's doing, and the server's reset leaves the handler running as the client's own does.
        (string What, byte[] Frames, uint Code)[] errors =
        [
            ("a WINDOW_UPDATE past 2^31-1", WindowUpdate(1, int.MaxValue), 0x3),
            ("a PRIORITY of four octets", FrameBytes(0x2, 0, 1, [0, 0, 0, 0]), 0x6),
            ("DATA after its END_STREAM", Data(1, 1, endStream: false), 0x5),
        ];
        foreach ((string what, byte[] frames, uint code) in errors)
        {
            RegisterServerReset(runner, form, what, Get(1), frames, code);
        }
        if (form.StartsWith("a body reader"))
        {
            RegisterServerReset(runner, form, "a body past its content-length", PostOfLength(1, "1"), Data(1, 2, endStream: false), 0x1);
            RegisterServerReset(runner, form, "DATA past its window", Post(1), Fill(1, 65536), 0x3);
        }
        else
        {
            runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 1, two requests that a stream error reset as they arrived, with no handler yet, leave their places", () =>
            {
                var handlers = new HeldHandlers();
                using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 1 });
                Task run = handlers.Serve(client, form);
                client.Drain();

                client.Feed([.. Open(), .. Post(1), .. FrameBytes(0x2, 0, 1, [0, 0, 0, 0]), .. Post(3), .. FrameBytes(0x2, 0, 3, [0, 0, 0, 0]), .. Get(5)]);
                Assert.Equal("RST_STREAM 1 0x6, RST_STREAM 3 0x6", Errors(client.Drain()));
                Assert.Equal("5", handlers.Started);
                client.Close(run);
            });
        }
    }

    private static void RegisterServerReset(Runner runner, string form, string what, byte[] request, byte[] error, uint code)
    {
        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 1, a handler whose stream {what} had reset counts like one the client reset, until it returns", () =>
        {
            var handlers = new HeldHandlers();
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 1, InitialWindowSize = 65535 });
            Task run = handlers.Serve(client, form);
            client.Drain();

            client.Feed([.. Open(), .. request]);
            foreach (byte[] piece in error.Chunk(16 * 1024))
            {
                client.Feed(piece);
            }
            client.Feed([.. Get(3), .. RstStream(3, Cancel)]);
            client.Feed(Get(5));
            Assert.Equal($"RST_STREAM 1 0x{code:x}, RST_STREAM 5 0x7", Errors(client.Drain()));

            handlers.LetAnswer(1);
            client.Feed(Get(7));
            Assert.Equal("", Errors(client.Drain()));
            Assert.Equal("1, 3, 7", handlers.Started);
            client.Close(run);
        });
    }

    // The handler has returned, and its answer waits for the client's credit.
    private static void RegisterWaitingForCredit(Runner runner, string form)
    {
        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 2, a third request is refused while two answers wait for credit, and one is served once one of them is out", () =>
        {
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 2 });
            Task run = ServeAnswer(client, form, new byte[5]);
            client.Drain();

            client.Feed([.. Open((InitialWindowSize, 0)), .. Get(1), .. Get(3)]);
            client.Feed(Get(5));
            Assert.Equal("RST_STREAM 5 0x7", Errors(client.Drain()));

            client.Feed(WindowUpdate(1, 5));
            Assert.True(client.Drain().Any(f => f.StreamId == 1 && f.EndStream), "stream 1's answer never ended");
            client.Feed([.. Get(7), .. WindowUpdate(7, 5)]);
            List<Frame> frames = client.Drain();
            Assert.Equal("", Errors(frames));
            Assert.True(frames.Any(f => f.StreamId == 7 && f.EndStream), "stream 7 was not answered");
            client.Close(run);
        });

        // In the same read as the credit, before the flush that carries the end is over: the client may have it already.
        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 1, an answer's END_STREAM frees its place when it is written, not once it is flushed", () =>
        {
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 1 });
            Task run = ServeAnswer(client, form, new byte[5]);
            client.Drain();

            client.Feed([.. Open((InitialWindowSize, 0)), .. Get(1)]);
            client.Drain();
            client.Feed(WindowUpdate(1, 5));
            Assert.Equal(1, client.PendingFlushes);
            client.Feed([.. Get(3), .. WindowUpdate(3, 5)]);
            List<Frame> frames = client.Drain();
            Assert.Equal("", Errors(frames));
            Assert.True(frames.Any(f => f.StreamId == 3 && f.EndStream), "stream 3 was not answered");
            client.Close(run);
        });

        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 1, an answer waiting for credit whose stream the client resets frees its place, each time", () =>
        {
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 1 });
            Task run = ServeAnswer(client, form, new byte[5]);
            client.Drain();

            client.Feed(Open((InitialWindowSize, 0)));
            for (int stream = 1; stream <= 9; stream += 2)
            {
                client.Feed(Get(stream));
                List<Frame> frames = client.Drain();
                Assert.Equal("", Errors(frames));
                Assert.True(frames.Any(f => f.StreamId == stream && f.Type == Frame.Headers), $"stream {stream} was not answered");
                client.Feed(RstStream(stream, Cancel));
            }
            client.Close(run);
        });
    }

    private static void RegisterDuringFlush(Runner runner, string form)
    {
        runner.Test($"h2 stream limit ({form}): with MaxConcurrentStreams 2, the fifth request during one flush is refused, answered as the others are, and the next is served once that flush is over", () =>
        {
            var handlers = new HeldHandlers { AnswersAtOnce = new byte[5] };
            using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = 2 });
            Task run = handlers.Serve(client, form);
            client.Drain();

            client.Feed(Open());
            for (int stream = 1; stream <= 9; stream += 2)
            {
                client.Feed(Get(stream));
            }
            Assert.Equal(1, client.PendingFlushes);
            client.ReleaseFlush();
            client.Feed(Get(11));   // the flush now in flight carries the answers, and the client may have them already
            Assert.Equal("RST_STREAM 9 0x7", Errors(client.Drain()));
            Assert.Equal("1, 3, 5, 7, 11", handlers.Started);
            client.Close(run);
        });

        // A handler returns once its answer is flushed, or, if its flush carries the ones queued behind it, after those. So with
        // a writer a request can have to wait for one of them to return.
        runner.Test($"h2 stream limit ({form}): a client that keeps to MaxConcurrentStreams, by the answers that have reached it, is never refused, and has every request served", () =>
        {
            for (int seed = 0; seed < 40; seed++)
            {
                var random = new Random(seed);
                int limit = random.Next(1, 5);
                var handlers = new HeldHandlers();
                using var client = new StrictClient(new Http2Options { MaxConcurrentStreams = limit });
                Task run = handlers.Serve(client, form);
                client.Drain();
                client.Feed(Open());

                var open = new HashSet<int>();
                var unanswered = new List<int>();
                int next = 1;
                for (int step = 0; step < 500; step++)
                {
                    int what = random.Next(4);
                    if (what == 0 && open.Count < limit)
                    {
                        client.Feed(Get(next));
                        open.Add(next);
                        unanswered.Add(next);
                        next += 2;
                    }
                    else if (what == 1 && unanswered.Where(handlers.HasStarted).ToList() is { Count: > 0 } held)
                    {
                        int stream = held[random.Next(held.Count)];
                        unanswered.Remove(stream);
                        handlers.LetAnswer(stream);
                    }
                    else if (what > 1 && client.PendingFlushes > 0)
                    {
                        List<Frame> frames = Frame.Walk(client.InFlight);
                        if (what == 3)
                        {
                            client.ReleaseFlush();
                        }
                        else
                        {
                            frames = frames[..random.Next(frames.Count + 1)];
                        }
                        Assert.True(Errors(frames) == "", $"seed {seed}, limit {limit}, step {step}: {Errors(frames)}, with {open.Count} streams open");
                        open.ExceptWith(frames.Where(f => f.EndStream && f.StreamId != 0).Select(f => f.StreamId));
                    }
                }
                Assert.True(next > 60, $"seed {seed}: only {next / 2} requests were sent");
                client.Drain();
                Assert.Equal(next / 2, handlers.Count);
                client.Close(run);
            }
        });
    }

    /// <summary>A handler of any form that notes its stream, then waits to be let go before it answers, or answers at once.</summary>
    private sealed class HeldHandlers
    {
        private readonly Dictionary<int, TaskCompletionSource> _gates = [];
        private readonly List<int> _started = [];

        public byte[]? AnswersAtOnce { get; init; }

        public string Started => string.Join(", ", _started);

        public int Count => _started.Count;

        public bool HasStarted(int streamId) => _gates.ContainsKey(streamId);

        public void LetAnswer(int streamId) => _gates[streamId].SetResult();

        public Task Serve(StrictClient client, string form) => form switch
        {
            "the whole request" => client.Connection.RunAsync(async request => await Answered(request)),
            "a body reader" => client.Connection.RunAsync(async (request, _) => await Answered(request)),
            "a writer" => client.Connection.RunAsync(Write),
            _ => client.Connection.RunAsync((request, _, writer) => Write(request, writer)),
        };

        private async ValueTask<Http2Response> Answered(Http2Request request)
        {
            await Hold(request);
            return new Http2Response { Status = 200, Body = AnswersAtOnce };
        }

        private async ValueTask Write(Http2Request request, Http2ResponseWriter writer)
        {
            await Hold(request);
            writer.WriteHeaders(new Http2Response { Status = 200 });
            writer.Write(AnswersAtOnce);
            await writer.CompleteAsync();
        }

        private Task Hold(Http2Request request)
        {
            _started.Add(request.StreamId);
            if (AnswersAtOnce is not null)
            {
                return Task.CompletedTask;
            }
            return (_gates[request.StreamId] = new TaskCompletionSource()).Task;
        }
    }

    private static Task ServeAnswer(StrictClient client, string form, byte[] body)
        => new HeldHandlers { AnswersAtOnce = body }.Serve(client, form);

    // 0x0F 0x0D is static 28, content-length, as a literal that isn't indexed.
    private static byte[] PostOfLength(int streamId, string length)
        => FrameBytes(0x1, 0x4, streamId, [0x83, 0x86, 0x84, 0x0F, 0x0D, (byte)length.Length, .. Encoding.ASCII.GetBytes(length)]);
}
