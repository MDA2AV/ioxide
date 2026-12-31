using ioxide;
using ioxide.http3;
using ioxide.nghttp3;
using static Ioxide.Tests.H3ErrorCodeTests;

namespace Ioxide.Tests;

/// <summary>
/// Requests whose handler still runs. When a client cancels one or has its answer, its stream closes and the handler may run
/// on, so the stack tells the transport which streams are in use: from a request's dispatch until its handler returns.
/// QuicStreamsInUseTests has what the transport makes of it.
/// </summary>
internal static class H3UnansweredTests
{
    private const ulong H3RequestCancelled = 0x010c;

    /// <summary>A GET framed by hand, like WellFormedGet but with an :authority, as nghttp3 refuses an empty one.</summary>
    internal static readonly byte[] Get = [0x01, 0x10, 0x00, 0x00, 0xD1, 0xD7, 0xC1, 0x50, 0x09, .. "localhost"u8];

    public static void Register(Runner runner)
    {
        foreach (string stack in new[] { "http3", "nghttp3" })
        foreach (bool withReader in new[] { false, true })
        foreach (bool withWriter in new[] { false, true })
        {
            bool reader = withReader, writer = withWriter;
            string form = $"{stack}/unanswered ({(reader ? "a body reader" : "the whole request")}, {(writer ? "a response writer" : "a whole response")})";

            runner.Test($"{form}: a request's stream is in use until its handler returns, cancelled or not", () =>
            {
                var rig = new Rig(stack, reader, writer);
                long other = rig.Ask();   // each end gives back its own stream and no other
                string[] endings = !writer ? ["returns", "returns a large body", "throws", "answers null"]
                    : ["returns", "throws", "throws past its headers", "completes", "completes and throws", .. stack == "nghttp3" ? (string[])["resets"] : []];
                foreach (string how in endings)
                foreach (bool cancelled in stack == "nghttp3" && how is "resets" or "throws past its headers" ? [true] : new[] { false, true })   // a reset its client still has to learn of needs a reactor
                {
                    string what = $"a handler that {how}, its request {(cancelled ? "" : "not ")}cancelled";
                    long stream = rig.Ask();
                    AssertInUse(rig.Quic, $"{what}: while it runs", other, stream);
                    if (cancelled)
                    {
                        rig.Cancel(stream);
                        AssertInUse(rig.Quic, $"{what}: once it is cancelled", other, stream);
                    }
                    rig.End(stream, how);
                    bool runsOn = how is "completes" or "resets";
                    AssertInUse(rig.Quic, $"{what}: once it has", runsOn ? [other, stream] : [other]);
                    if (!cancelled)
                    {
                        rig.Close(stream);
                    }
                    if (runsOn)
                    {
                        AssertInUse(rig.Quic, $"{what}: its stream closed, and it runs on", other, stream);
                        rig.End(stream, "");
                    }
                    AssertInUse(rig.Quic, $"{what}: after it", other);
                }
                rig.End(other, "returns");
                AssertInUse(rig.Quic, "after the last one");
                rig.AssertOpen();
            });

            foreach (bool throws in new[] { false, true })
            {
                runner.Test($"{form}: a handler that {(throws ? "throws" : "answers")} at once leaves no stream in use", () =>
                {
                    var rig = new Rig(stack, reader, writer) { AtOnce = true, Throws = throws };
                    for (int i = 0; i < 3; i++)
                    {
                        long stream = rig.Ask();
                        AssertInUse(rig.Quic, $"request {i}");
                        Assert.True(rig.Quic.Sent.Any(s => s.StreamId == stream && s.Fin), $"control: request {i} was not answered");
                    }
                    rig.AssertOpen();
                });
            }
        }

        foreach (string form in new[] { "a handler that returns", "a handler that answers at once", "a handler that awaits", "a body reader" })
        {
            runner.Test($"http3/unanswered ({form}): a stream is in use while its answer waits for the connection to drain, cancelled or not", () =>
            {
                var quic = new RecordingQuic { Full = true };
                var ready = new List<TaskCompletionSource>();
                static Http3Response Answer() => new() { Status = 200, Body = new byte[5000] };
                async ValueTask<Http3Response> AwaitAndAnswer()
                {
                    var own = new TaskCompletionSource();
                    ready.Add(own);
                    await own.Task;
                    return Answer();
                }
                var connection = new Http3Connection(quic);
                Task run = form switch
                {
                    "a handler that returns" => connection.RunAsync(static _ => Answer()),
                    "a handler that answers at once" => connection.RunAsync(static _ => ValueTask.FromResult(Answer())),
                    "a handler that awaits" => connection.RunAsync(_ => AwaitAndAnswer()),
                    _ => connection.RunAsync((_, _) => AwaitAndAnswer()),
                };
                foreach (long stream in new long[] { 0, 4, 8, 12 })
                {
                    Feed(quic, stream, fin: true);
                }
                AssertInUse(quic, "all four asked for", 0, 4, 8, 12);
                Cancel(quic, 12, whole: true);
                AssertInUse(quic, "the last one cancelled", 0, 4, 8, 12);
                ready.ForEach(static own => own.SetResult());
                Assert.Equal(4, quic.Sent.Count(static s => s.StreamId % 4 == 0));   // control: the head of each, and no body
                AssertInUse(quic, "all four answered, and no body sent", 0, 4, 8, 12);
                Cancel(quic, 4, whole: true);
                AssertInUse(quic, "the second one cancelled", 0, 4, 8, 12);

                quic.Full = false;
                quic.OnSendCapacityAvailable!();
                AssertInUse(quic, "the connection drained");
                Assert.True(new long[] { 0, 8 }.All(stream => quic.Sent.Any(s => s.StreamId == stream && s.Fin)), "an answer was not sent");
                Assert.True(!run.IsCompleted && quic.ClosedWith is null, $"the connection ended: {run.Status}, 0x{quic.ClosedWith:x}");
            });
        }

        runner.Test("http3/unanswered: a handler whose answer's end waits for the connection to drain goes on once its client cancels", () =>
        {
            var quic = new RecordingQuic { Full = true };
            bool ended = false;
            _ = new Http3Connection(quic).RunAsync(async (_, writer) =>
            {
                writer.WriteHeaders(new Http3Response { Status = 200 });
                await writer.CompleteAsync();
                ended = true;
            });
            Feed(quic, 0, fin: true);
            Assert.True(!ended, "control: the end did not wait, so this proves nothing");
            AssertInUse(quic, "the end waits", 0);
            Cancel(quic, 0, whole: true);
            Assert.True(ended, "the client cancelled, and the handler still waits to send it an end");
            AssertInUse(quic, "the handler ended");
        });

        runner.Test("http3/unanswered: a flush behind the end of its answer sends nothing and reports IsCompleted", () =>
        {
            var quic = new RecordingQuic();
            bool? completed = null;
            _ = new Http3Connection(quic).RunAsync(async (_, writer) =>
            {
                writer.WriteHeaders(new Http3Response { Status = 200 });
                await writer.CompleteAsync();
                writer.GetSpan(4)[..4].Fill((byte)'x');
                writer.Advance(4);
                completed = (await writer.FlushAsync()).IsCompleted;
            });
            Feed(quic, 0, fin: true);

            Assert.Equal(true, completed);
            var answer = quic.Sent.Where(s => s.StreamId == 0).ToList();
            Assert.True(answer.Count == 2 && answer[1] is { Fin: true, Bytes.Length: 0 }, $"the stream was sent {string.Join(", ", answer.Select(s => $"{s.Bytes.Length}{(s.Fin ? " and its end" : "")}"))}");
        });
    }

    // And each stream unmarked once: another time would give its place to the client again.
    private static void AssertInUse(RecordingQuic quic, string when, params long[] streams)
    {
        Assert.True(quic.InUse.SetEquals(streams), $"{when}: expected streams [{string.Join(", ", streams)}] in use, got [{string.Join(", ", quic.InUse)}]");
        Assert.True(quic.UnmarkedTwice.Count == 0, $"{when}: streams [{string.Join(", ", quic.UnmarkedTwice)}] unmarked and not in use");
    }

    // A GET, or only its HEADERS, in a read of its own, which the run loop serves before this returns.
    private static void Feed(RecordingQuic quic, long stream, bool fin)
    {
        Assert.True(quic.EnqueueStreamData(stream, Get, fin), "the recv ring rejected the item");
        quic.SignalDataArrived();
    }

    // What the transport reports of a request its client cancels: no reset of one that had arrived whole.
    private static void Cancel(RecordingQuic quic, long stream, bool whole)
    {
        quic.Gone.Add(stream);
        foreach (QuicStreamEvent kind in (QuicStreamEvent[])[.. whole ? [] : new[] { QuicStreamEvent.Reset }, QuicStreamEvent.StopSending, QuicStreamEvent.Closed])
        {
            Assert.True(quic.EnqueueStreamEvent(stream, kind, H3RequestCancelled), "the recv ring rejected the item");
        }
        quic.SignalDataArrived();
    }

    /// <summary>A connection whose handlers wait until the test tells each how to end, or answer or throw at once.</summary>
    private sealed class Rig
    {
        public readonly RecordingQuic Quic = new();
        public bool AtOnce;
        public bool Throws;   // out of the call itself, with no task to carry it
        private readonly Dictionary<long, TaskCompletionSource<string>> _running = [];
        private readonly Task _run;
        private readonly bool _withReader;
        private long _next;

        public Rig(string stack, bool withReader, bool withWriter)
        {
            _withReader = withReader;
            var http3 = new Http3Connection(Quic);
            var nghttp3 = new Nghttp3Connection(Quic, new Nghttp3Options { OnHandlerFault = static (_, _) => { } });
            _run = (stack, withReader, withWriter) switch
            {
                ("http3", false, false) => http3.RunAsync(request => Whole(request.StreamId, static body => new Http3Response { Status = 200, Body = body })),
                ("http3", true, false) => http3.RunAsync((Http3Request request, Http3BodyReader _) => Whole(request.StreamId, static body => new Http3Response { Status = 200, Body = body })),
                ("http3", false, true) => http3.RunAsync((Http3Request _, Http3ResponseWriter writer) => Managed(writer)),
                ("http3", true, true) => http3.RunAsync((_, _, writer) => Managed(writer)),
                (_, false, false) => nghttp3.RunAsync(request => Whole(request.StreamId, static body => new Nghttp3Response { Status = 200, Body = body })),
                (_, true, false) => nghttp3.RunAsync((Nghttp3Request request, Nghttp3BodyReader _) => Whole(request.StreamId, static body => new Nghttp3Response { Status = 200, Body = body })),
                (_, false, true) => nghttp3.RunAsync((Nghttp3Request _, Nghttp3ResponseWriter writer) => Native(writer)),
                _ => nghttp3.RunAsync((_, _, writer) => Native(writer)),
            };
        }

        /// <summary>A GET on a stream of its own; with a body reader its body is still to come.</summary>
        public long Ask()
        {
            long stream = _next;
            _next += 4;
            Feed(Quic, stream, fin: !_withReader);
            return stream;
        }

        public void Cancel(long stream) => H3UnansweredTests.Cancel(Quic, stream, whole: !_withReader);

        public void Close(long stream)
        {
            Quic.Gone.Add(stream);
            Assert.True(Quic.EnqueueStreamEvent(stream, QuicStreamEvent.Closed, 0), "the recv ring rejected the item");
            Quic.SignalDataArrived();
        }

        public void End(long stream, string how)
        {
            Assert.True(_running.Remove(stream, out TaskCompletionSource<string>? handler), $"no handler runs for stream {stream}");
            handler!.SetResult(how);
        }

        public void AssertOpen() => Assert.True(!_run.IsCompleted && Quic.ClosedWith is null, $"the connection ended: {_run.Status}, 0x{Quic.ClosedWith:x}");

        private Task<string> Wait(long stream) => AtOnce ? Task.FromResult("") : (_running[stream] = new TaskCompletionSource<string>()).Task;

        private static InvalidOperationException Failed() => new("the handler failed, for the test");

        private ValueTask<T> Whole<T>(long stream, Func<byte[], T> answer) => Throws ? throw Failed() : Answer(stream, answer);

        private async ValueTask<T> Answer<T>(long stream, Func<byte[], T> answer) => await Wait(stream) switch
        {
            "throws" => throw Failed(),
            "answers null" => default!,
            "returns a large body" => answer(new byte[5000]),
            _ => answer("ok"u8.ToArray()),
        };

        private ValueTask Managed(Http3ResponseWriter writer)
            => Throws ? throw Failed() : Streamed(writer.StreamId, () => writer.WriteHeaders(new Http3Response { Status = 200 }), writer.CompleteAsync, reset: null);

        private ValueTask Native(Nghttp3ResponseWriter writer)
            => Throws ? throw Failed() : Streamed(writer.StreamId, () => writer.WriteHeaders(new Nghttp3Response { Status = 200 }), writer.CompleteAsync, () => writer.ResetStreamAsync());

        private async ValueTask Streamed(long stream, Action writeHeaders, Func<ValueTask> complete, Func<ValueTask>? reset)
        {
            string how = await Wait(stream);
            if (how == "resets")
            {
                await reset!();
            }
            else if (how != "throws")
            {
                writeHeaders();
            }
            if (how.StartsWith("completes"))
            {
                await complete();
            }
            if (how.Contains("throws"))
            {
                throw Failed();
            }
            if (how is "completes" or "resets")
            {
                await Wait(stream);
            }
        }
    }
}
