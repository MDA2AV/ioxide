using ioxide;
using ioxide.http3;
using ioxide.nghttp3;
using static Ioxide.Tests.H3ErrorCodeTests;
using static Ioxide.Tests.H3FieldSectionTests;

namespace Ioxide.Tests;

/// <summary>
/// How many requests of one connection may wait for their answer. The transport bounds the streams a client has open,
/// but it closes one the client cancels while the request's handler runs on, or its answer waits to be sent.
/// </summary>
internal static class H3UnansweredTests
{
    private const ulong H3RequestRejected = 0x010b;
    private const ulong H3RequestCancelled = 0x010c;

    // The request streams the transport lets a client have open, and the requests that may wait for an answer: a client
    // that cancels all of its streams can ask for as many again.
    private const int Streams = 100;
    private const int Limit = 2 * Streams;

    public static void Register(Runner runner)
    {
        foreach (string stack in new[] { "http3", "nghttp3" })
        foreach (bool withReader in new[] { false, true })
        foreach (bool withWriter in new[] { false, true })
        {
            bool reader = withReader, writer = withWriter;
            string form = $"{stack}/unanswered ({(reader ? "a body reader" : "the whole request")}, {(writer ? "a response writer" : "a whole response")})";

            runner.Test($"{form}: a request its client cancels counts until its handler ends: behind 200 of them a new one is reset with H3_REQUEST_REJECTED, and once one ends the next is served", () =>
            {
                var rig = new Rig(stack, reader, writer);
                string[] endings = !writer ? ["returns", "throws", "answers null"]
                    : ["returns", "throws", "throws past its headers", "completes", "completes and throws", .. stack == "nghttp3" ? (string[])["resets"] : []];
                foreach (string how in endings.SelectMany(how => new[] { how, how }))   // each lets go of its own count, and of no other's
                {
                    long ended = rig.Ask(), cancelled = rig.Ask();
                    rig.End(ended, how);
                    rig.Close(ended);
                    rig.Cancel(cancelled);
                    rig.End(cancelled, how);
                    if (how == "completes")
                    {
                        rig.End(ended, "");   // it ran on
                        rig.End(cancelled, "");
                    }
                }
                Assert.Equal(0, rig.Running.Count);
                rig.Quic.Resets.Clear();

                long first = rig.Ask();
                rig.Cancel(first);
                for (int i = 1; i < Limit; i++)
                {
                    rig.Cancel(rig.Ask());
                }
                Assert.Equal(Limit, rig.Running.Count);
                Assert.True(rig.Quic.Resets.Count == 0, $"control: {rig.Quic.Resets.Count} of the first {Limit} were reset, the first with 0x{rig.Quic.Resets.FirstOrDefault().Code:x}");

                long refused = rig.Ask();
                Assert.Equal(Limit, rig.Running.Count);
                Assert.True(rig.Quic.Resets.SequenceEqual([(refused, H3RequestRejected)]), $"expected stream {refused} alone reset with H3_REQUEST_REJECTED, got [{string.Join(", ", rig.Quic.Resets)}]");
                rig.Close(refused);

                rig.End(first, "returns");
                long served = rig.Ask();
                Assert.True(rig.Running.ContainsKey(served) && rig.Quic.Resets.Count == 1, "a handler ended, and the next request was still refused");
                rig.AssertOpen();
            });

            runner.Test($"{form}: control: a client that keeps to the 100 streams it may have open is served{(writer ? ", though the handlers that answered it run on" : "")}", () =>
            {
                var rig = new Rig(stack, reader, writer);
                for (int round = 0; round < 3; round++)
                {
                    long[] streams = [.. Enumerable.Range(0, Streams).Select(_ => rig.Ask())];
                    Assert.True(streams.All(rig.Running.ContainsKey), $"round {round}: only {streams.Count(rig.Running.ContainsKey)} of {Streams} reached the handler");
                    foreach (long stream in streams)
                    {
                        rig.End(stream, writer ? "completes" : "returns");
                        rig.Close(stream);
                    }
                }
                Assert.Equal(writer ? 3 * Streams : 0, rig.Running.Count);
                Assert.True(rig.Quic.Resets.Count == 0, $"{rig.Quic.Resets.Count} streams were reset, the first with 0x{rig.Quic.Resets.FirstOrDefault().Code:x}");
                rig.AssertOpen();
            });
        }

        foreach (string form in new[] { "a handler that returns", "a handler that may await", "a body reader" })
        {
            runner.Test($"http3/unanswered ({form}): answers that wait for the connection to drain count, their requests cancelled or not", () =>
            {
                var quic = new RecordingQuic { Full = true };
                int served = 0;
                Http3Response Answer() { served++; return new Http3Response { Status = 200, Body = new byte[5000] }; }
                var connection = new Http3Connection(quic);
                Task run = form switch
                {
                    "a handler that returns" => connection.RunAsync(_ => Answer()),
                    "a handler that may await" => connection.RunAsync(_ => ValueTask.FromResult(Answer())),
                    _ => connection.RunAsync((_, _) => ValueTask.FromResult(Answer())),
                };
                for (long i = 0; i <= Limit; i++)
                {
                    Feed(quic, i * 4, Headers(Get), fin: true);
                    Cancel(quic, i * 4, whole: true);
                }
                Assert.Equal(Limit, served);
                Assert.True(quic.Resets.SequenceEqual([(Limit * 4L, H3RequestRejected)]), $"expected the last stream alone reset with H3_REQUEST_REJECTED, got [{string.Join(", ", quic.Resets)}]");

                quic.Full = false;
                quic.OnSendCapacityAvailable!();
                Feed(quic, (Limit + 1) * 4, Headers(Get), fin: true);
                Assert.Equal(Limit + 1, served);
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
            Feed(quic, 0, Headers(Get), fin: true);
            Assert.True(!ended, "control: the end did not wait, so this proves nothing");
            Cancel(quic, 0, whole: true);
            Assert.True(ended, "the client cancelled, and the handler still waits to send it an end");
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
            Feed(quic, 0, Headers(Get), fin: true);

            Assert.Equal(true, completed);
            var answer = quic.Sent.Where(s => s.StreamId == 0).ToList();
            Assert.True(answer.Count == 2 && answer[1] is { Fin: true, Bytes.Length: 0 }, $"the stream was sent {string.Join(", ", answer.Select(s => $"{s.Bytes.Length}{(s.Fin ? " and its end" : "")}"))}");
        });
    }

    // What the transport reports of a request its client cancels: no reset of one that had arrived whole.
    private static void Cancel(RecordingQuic quic, long stream, bool whole)
    {
        foreach (QuicStreamEvent kind in (QuicStreamEvent[])[.. whole ? [] : new[] { QuicStreamEvent.Reset }, QuicStreamEvent.StopSending, QuicStreamEvent.Closed])
        {
            Assert.True(quic.EnqueueStreamEvent(stream, kind, H3RequestCancelled), "the recv ring rejected the item");
        }
        quic.SignalDataArrived();
    }

    /// <summary>A connection whose handlers wait until the test tells each how to end.</summary>
    private sealed class Rig
    {
        public readonly RecordingQuic Quic = new();
        public readonly Dictionary<long, TaskCompletionSource<string>> Running = [];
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
                ("http3", false, false) => http3.RunAsync(request => Whole(request.StreamId, Http3Response.Text("ok"))),
                ("http3", true, false) => http3.RunAsync((Http3Request request, Http3BodyReader _) => Whole(request.StreamId, Http3Response.Text("ok"))),
                ("http3", false, true) => http3.RunAsync((Http3Request _, Http3ResponseWriter writer) => Managed(writer)),
                ("http3", true, true) => http3.RunAsync((_, _, writer) => Managed(writer)),
                (_, false, false) => nghttp3.RunAsync(request => Whole(request.StreamId, Nghttp3Response.Text("ok"))),
                (_, true, false) => nghttp3.RunAsync((Nghttp3Request request, Nghttp3BodyReader _) => Whole(request.StreamId, Nghttp3Response.Text("ok"))),
                (_, false, true) => nghttp3.RunAsync((Nghttp3Request _, Nghttp3ResponseWriter writer) => Native(writer)),
                _ => nghttp3.RunAsync((_, _, writer) => Native(writer)),
            };
        }

        /// <summary>A GET on a stream of its own; with a body reader its body is still to come.</summary>
        public long Ask()
        {
            long stream = _next;
            _next += 4;
            Feed(Quic, stream, Headers(Get), fin: !_withReader);
            return stream;
        }

        public void Cancel(long stream) => H3UnansweredTests.Cancel(Quic, stream, whole: !_withReader);

        public void Close(long stream)
        {
            Assert.True(Quic.EnqueueStreamEvent(stream, QuicStreamEvent.Closed, 0), "the recv ring rejected the item");
            Quic.SignalDataArrived();
        }

        public void End(long stream, string how)
        {
            Assert.True(Running.Remove(stream, out TaskCompletionSource<string>? handler), $"no handler runs for stream {stream}");
            handler!.SetResult(how);
        }

        public void AssertOpen() => Assert.True(!_run.IsCompleted && Quic.ClosedWith is null, $"the connection ended: {_run.Status}, 0x{Quic.ClosedWith:x}");

        private Task<string> Wait(long stream) => (Running[stream] = new TaskCompletionSource<string>()).Task;

        private async ValueTask<T> Whole<T>(long stream, T answer) => await Wait(stream) switch
        {
            "throws" => throw new InvalidOperationException("the handler failed, for the test"),
            "answers null" => default!,
            _ => answer,
        };

        private ValueTask Managed(Http3ResponseWriter writer)
            => Streamed(writer.StreamId, () => writer.WriteHeaders(new Http3Response { Status = 200 }), writer.CompleteAsync, reset: null);

        private ValueTask Native(Nghttp3ResponseWriter writer)
            => Streamed(writer.StreamId, () => writer.WriteHeaders(new Nghttp3Response { Status = 200 }), writer.CompleteAsync, () => writer.ResetStreamAsync());

        private async ValueTask Streamed(long stream, Action writeHeaders, Func<ValueTask> complete, Func<ValueTask>? reset)
        {
            string how = await Wait(stream);
            if (how == "resets")
            {
                await reset!();
                return;
            }
            if (how != "throws")
            {
                writeHeaders();
            }
            if (how.StartsWith("completes"))
            {
                await complete();
            }
            if (how.Contains("throws"))
            {
                throw new InvalidOperationException("the handler failed, for the test");
            }
            if (how == "completes")
            {
                await Wait(stream);
            }
        }
    }
}
