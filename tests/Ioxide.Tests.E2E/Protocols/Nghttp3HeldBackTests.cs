using System.Runtime.CompilerServices;
using System.Text;
using ioxide;
using ioxide.nghttp3;
using static Ioxide.Tests.H3ErrorCodeTests;
using static Ioxide.Tests.H3FieldSectionTests;

namespace Ioxide.Tests;

/// <summary>
/// With a QPACK dynamic table, HEADERS may refer to entries the peer's encoder stream has yet to bring, and nghttp3 holds
/// what comes behind them until it does. What it holds is not credited, so the peer can send a window of it and no more, and
/// in the end every byte is credited once.
/// </summary>
internal static class Nghttp3HeldBackTests
{
    // The encoder stream: its type, a table of 4096 bytes, and an entry with a literal name.
    private static readonly byte[] Table = [0x02, 0x3F, 0xE1, 0x1F];
    private static readonly byte[] Entry = [0x43, .. "x-a"u8, 0x01, (byte)'v'];
    private const long EncoderStream = 2;

    // Required Insert Count 1, a GET, and the entry it counts. nghttp3 reads the first two bytes and holds the rest back.
    private static readonly byte[] Waiting = [0x02, 0x00, .. Get, 0x80];

    private static readonly byte[] More = [0x00, 0x03, .. "end"u8];   // a last DATA frame

    private const ulong H3RequestCancelled = 0x010c;
    private const int Piece = 10_000;

    public static void Register(Runner runner)
    {
        foreach (bool withReader in new[] { false, true })
        {
            bool reader = withReader;
            string form = $"nghttp3/held back ({(reader ? "a body reader" : "the whole request")})";

            runner.Test($"{form}: what comes behind HEADERS that wait for the encoder stream is paced and not credited, then served and credited once", () =>
            {
                var quic = new RecordingQuic();
                List<string> served = Serve(quic, reader, out Task run);
                Feed(quic, EncoderStream, Table, fin: false);
                Feed(quic, 0, Headers(Waiting, prefixed: true), fin: false);
                byte[] body = [0x00, .. Varint(10 * Piece), .. Enumerable.Repeat((byte)'b', 10 * Piece)];
                foreach (byte[] piece in body.Chunk(Piece))
                {
                    Feed(quic, 0, piece, fin: false);
                }
                Assert.True(quic.Paced.Contains(0), "the stream was not paced");
                Assert.True(quic.Credited.GetValueOrDefault(0) == 0 && served.Count == 0, $"{quic.Credited.GetValueOrDefault(0)} bytes were credited and {served.Count} requests served while the HEADERS waited");

                Feed(quic, EncoderStream, Entry, fin: false);
                AssertCreditedOnce(quic);
                Assert.True(quic.Paced.Contains(0), "what the transport queued while the stream was paced would be credited by nobody");
                Feed(quic, 0, More, fin: true);
                Assert.True(served.SequenceEqual([$"0 x-a=v {10 * Piece + 3}"]), $"the handler was handed: {string.Join(" / ", served)}");
                AssertCreditedOnce(quic);
                Event(quic, QuicStreamEvent.Closed);
                AssertCreditedOnce(quic);
                AssertOpen(quic, run);
            });

            runner.Test($"{form}: HEADERS that wait and a body behind them are credited once, however two packets bring them and wherever the entry comes", () =>
            {
                byte[][] frames = [Headers(Waiting, prefixed: true), [0x00], [.. Varint(4 * Piece), .. new byte[Piece]], new byte[Piece], new byte[Piece]];
                for (int first = 1; first <= frames.Length; first++)   // how many the first packet brings
                {
                    for (int ahead = 1; ahead <= frames.Length; ahead++)   // how many come ahead of the entry
                    {
                        var quic = new RecordingQuic();
                        List<string> served = Serve(quic, reader, out Task run);
                        Feed(quic, EncoderStream, Table, fin: false);
                        for (int i = 0; i < frames.Length; i++)
                        {
                            if (i == first)
                            {
                                quic.SignalDataArrived();
                            }
                            if (i == ahead)
                            {
                                quic.Deliver(EncoderStream, Entry, fin: false);
                            }
                            quic.Deliver(0, frames[i], fin: false);
                        }
                        quic.SignalDataArrived();
                        if (ahead == frames.Length)
                        {
                            Feed(quic, EncoderStream, Entry, fin: false);
                        }

                        string how = $"{first} of {frames.Length} in the first packet and {ahead} ahead of the entry";
                        Assert.True(first < frames.Length || !quic.Credited.ContainsKey(0), $"{how}: what was credited on arrival was credited again");
                        Feed(quic, 0, new byte[Piece], fin: false);
                        Feed(quic, 0, More, fin: true);
                        Assert.True(served.SequenceEqual([$"0 x-a=v {4 * Piece + 3}"]), $"{how}: the handler was handed: {string.Join(" / ", served)}");
                        Assert.True(Credited(quic) == quic.Arrived[0].Bytes, $"{how}: {Credited(quic)} bytes were credited of {quic.Arrived[0].Bytes}");
                        AssertOpen(quic, run);
                    }
                }
            });

            runner.Test($"{form}: a client that cancels while its HEADERS wait has what was held credited, once", () =>
            {
                foreach (bool entryComes in new[] { false, true })
                {
                    var quic = new RecordingQuic();
                    List<string> served = Serve(quic, reader, out Task run);
                    Feed(quic, EncoderStream, Table, fin: false);
                    Feed(quic, 0, Headers(Waiting, prefixed: true), fin: false);
                    for (int i = 0; i < 3; i++)
                    {
                        Feed(quic, 0, new byte[Piece], fin: false);
                    }
                    Event(quic, QuicStreamEvent.Reset);
                    Assert.Equal(0L, quic.Credited.GetValueOrDefault(0));   // nghttp3 still has it all
                    if (entryComes)
                    {
                        Feed(quic, EncoderStream, Entry, fin: false);
                        AssertCreditedOnce(quic);
                    }
                    Event(quic, QuicStreamEvent.Closed);
                    Feed(quic, EncoderStream, Entry, fin: false);

                    AssertCreditedOnce(quic);
                    Assert.True(served.Count == 0, $"the handler was handed: {string.Join(" / ", served)}");
                    AssertOpen(quic, run);
                }
            });

            runner.Test($"{form}: a request that is cancelled in the read that completes its HEADERS is credited once, whether they waited or not", () =>
            {
                foreach (bool waits in new[] { true, false })
                {
                    var quic = new RecordingQuic();
                    List<string> served = Serve(quic, reader, out Task run);
                    byte[] headers = Headers(Waiting, prefixed: true), body = [0x00, .. Varint(3 * Piece), .. new byte[Piece]];
                    if (waits)
                    {
                        Feed(quic, EncoderStream, Table, fin: false);
                        Feed(quic, 0, headers, fin: false);
                        Feed(quic, 0, body, fin: false);
                        quic.Deliver(EncoderStream, Entry, fin: false);
                    }
                    else
                    {
                        Feed(quic, EncoderStream, [.. Table, .. Entry], fin: false);
                        quic.Deliver(0, [.. headers, .. body], fin: false);
                    }
                    quic.EnqueueStreamEvent(0, QuicStreamEvent.Reset, H3RequestCancelled);
                    Event(quic, QuicStreamEvent.Closed);

                    AssertCreditedOnce(quic);
                    Assert.True(served.Count == 0, $"the handler was handed: {string.Join(" / ", served)}");
                    AssertOpen(quic, run);
                }
            });
        }

        runner.Test("nghttp3/held back: an upload that waited and whose handler returned without reading is credited once, what still arrives of it too", () =>
        {
            var quic = new RecordingQuic();
            var connection = new Nghttp3Connection(quic, new Nghttp3Options { QpackDynamicTableCapacity = 4096, QpackBlockedStreams = 100 });
            Task run = connection.RunAsync(static (_, _) => new ValueTask<Nghttp3Response>(Nghttp3Response.Text("ok")));
            Feed(quic, EncoderStream, Table, fin: false);
            Feed(quic, 0, Headers(Waiting, prefixed: true), fin: false);
            Feed(quic, 0, [0x00, .. Varint(3 * Piece), .. new byte[Piece]], fin: false);
            Feed(quic, EncoderStream, Entry, fin: false);
            Assert.True(quic.Sent.Any(s => s is { StreamId: 0, Fin: true }), "control: it was not answered with its upload still arriving");
            Feed(quic, 0, new byte[2 * Piece], fin: false);
            Feed(quic, 0, More, fin: true);

            AssertCreditedOnce(quic);
            Assert.Equal(1, StreamsPacedToTheirEnd(connection).Count);
            Event(quic, QuicStreamEvent.Closed);
            Assert.Equal(0, StreamsPacedToTheirEnd(connection).Count);
            AssertOpen(quic, run);
        });

        runner.Test("nghttp3/held back: a handler that ends while its upload's trailers wait has what they hold back credited once, whether their entry comes or not", () =>
        {
            foreach (bool entryComes in new[] { true, false })
            {
                var quic = new RecordingQuic();
                var end = new TaskCompletionSource();
                var connection = new Nghttp3Connection(quic, new Nghttp3Options { QpackDynamicTableCapacity = 4096, QpackBlockedStreams = 100 });
                Task run = connection.RunAsync(async (_, reader) =>
                {
                    await reader.ReadAsync();
                    await end.Task;
                    return Nghttp3Response.Text("ok");
                });
                Feed(quic, EncoderStream, Table, fin: false);
                Feed(quic, 0, [.. Headers(Get), .. More], fin: false);
                Feed(quic, 0, Headers([0x02, 0x00, 0x80], prefixed: true), fin: false);
                Feed(quic, 0, [0x21, .. Varint(Piece), .. new byte[Piece]], fin: false);   // a reserved frame, which may come anywhere
                Assert.True(StreamsPacedToTheirEnd(connection)[0].Held >= Piece, "control: the trailers held nothing back");

                end.SetResult();
                Assert.True(quic.Sent.Any(s => s is { StreamId: 0, Fin: true }), "control: the handler did not end");
                if (entryComes)
                {
                    Feed(quic, EncoderStream, Entry, fin: false);
                }
                Event(quic, QuicStreamEvent.Closed);
                AssertCreditedOnce(quic);
                AssertOpen(quic, run);
            }
        });

        runner.Test("nghttp3/held back: control: a request that waits for nothing is neither paced nor credited here, however it is cut", () =>
        {
            foreach (int size in new[] { 1, 7, 1200, 100_000 })
            {
                var quic = new RecordingQuic();
                List<string> served = Serve(quic, withReader: false, out Task run);
                Feed(quic, EncoderStream, [.. Table, .. Entry], fin: false);
                byte[] request = [.. Headers(Waiting, prefixed: true), 0x00, .. Varint(3000), .. new byte[3000], .. Headers([.. Field("x-b", "w")])];
                foreach (byte[] piece in request.Chunk(size))
                {
                    Feed(quic, 0, piece, fin: false);
                    Assert.True(quic.Paced.Count == 0 && quic.Credited.Count == 0, $"in pieces of {size}, the stream was paced or credited");
                }
                Feed(quic, 0, [], fin: true);
                Assert.True(served.SequenceEqual(["0 x-a=v 3000"]), $"in pieces of {size}, the handler was handed: {string.Join(" / ", served)}");
                AssertOpen(quic, run);
            }
        });

        runner.Test("nghttp3/held back: a request that waits a second time, for its trailers, is credited what was read in between, and the rest at its end", () =>
        {
            // How many of its three parts come ahead of the first entry, and whether all of them come in one packet.
            foreach ((int ahead, bool atOnce, bool secondComes) in new[] { (3, true, true), (3, true, false), (3, false, true), (3, false, false), (1, false, true), (1, false, false) })
            {
                var quic = new RecordingQuic();
                List<string> served = Serve(quic, withReader: false, out Task run);
                byte[] headers = Headers(Waiting, prefixed: true), body = [0x00, 0x03, .. "abc"u8];
                byte[] trailers = [.. Headers([0x03, 0x00, 0x80], prefixed: true), 0x21, 0x40, 0xC8, .. new byte[200]];   // for the next entry, and a reserved frame
                const int BehindTrailers = 1 + 203;   // their last byte, and that frame
                Feed(quic, EncoderStream, Table, fin: false);
                byte[][] parts = atOnce ? [[.. headers, .. body, .. trailers]] : [headers, body, trailers];
                for (int i = 0; i <= parts.Length; i++)
                {
                    if (i == Math.Min(ahead, parts.Length))
                    {
                        Assert.Equal(0L, quic.Credited.GetValueOrDefault(0));
                        Feed(quic, EncoderStream, Entry, fin: false);
                    }
                    if (i < parts.Length)
                    {
                        Feed(quic, 0, parts[i], fin: false);
                    }
                }

                // The first packet was credited on arrival.
                Assert.Equal(atOnce ? 0L : body.Length + trailers.Length - BehindTrailers, quic.Credited.GetValueOrDefault(0));
                if (secondComes)
                {
                    Feed(quic, EncoderStream, Entry, fin: false);
                    AssertCreditedOnce(quic);
                    Feed(quic, 0, [], fin: true);
                    Assert.True(served.SequenceEqual(["0 x-a=v 3"]), $"the handler was handed: {string.Join(" / ", served)}");
                }
                Event(quic, QuicStreamEvent.Closed);
                AssertCreditedOnce(quic);
                AssertOpen(quic, run);
            }
        });

        runner.Test("nghttp3/held back: trailers that wait for the encoder stream hold back what comes behind them too", () =>
        {
            var quic = new RecordingQuic();
            List<string> served = Serve(quic, withReader: false, out Task run);
            Feed(quic, EncoderStream, Table, fin: false);
            Feed(quic, 0, [.. Headers(Get), 0x00, 0x03, .. "abc"u8], fin: false);
            Feed(quic, 0, Headers([0x02, 0x00, 0x80], prefixed: true), fin: false);
            Assert.True(quic.Paced.Contains(0), "control: the trailers did not wait");
            long before = quic.Credited.GetValueOrDefault(0);
            for (int i = 0; i < 3; i++)
            {
                Feed(quic, 0, [0x21, .. Varint(Piece), .. new byte[Piece]], fin: false);   // a reserved frame, which may come anywhere
            }
            Assert.True(quic.Paced.Contains(0) && quic.Credited.GetValueOrDefault(0) == before, "what came behind the trailers was credited while they waited");

            Feed(quic, EncoderStream, Entry, fin: false);
            Feed(quic, 0, [], fin: true);
            Assert.True(served.SequenceEqual(["0  3"]), $"the handler was handed: {string.Join(" / ", served)}");
            AssertCreditedOnce(quic);
            AssertOpen(quic, run);
        });
    }

    private static void Event(RecordingQuic quic, QuicStreamEvent kind)
    {
        Assert.True(quic.EnqueueStreamEvent(0, kind, H3RequestCancelled), "the recv ring rejected the item");
        quic.SignalDataArrived();
    }

    private static List<string> Serve(RecordingQuic quic, bool withReader, out Task run)
    {
        var served = new List<string>();
        var connection = new Nghttp3Connection(quic, new Nghttp3Options { QpackDynamicTableCapacity = 4096, QpackBlockedStreams = 100 });
        void Note(Nghttp3Request request, int body)
            => served.Add($"{request.StreamId} {string.Join(",", request.Headers.AsSpan().ToArray().Select(h => $"{Ascii(h.Key)}={Ascii(h.Value)}"))} {body}");

        run = withReader
            ? connection.RunAsync(async (Nghttp3Request request, Nghttp3BodyReader reader) =>
            {
                int body = 0;
                for (ReadOnlyMemory<byte> chunk; !(chunk = await reader.ReadAsync()).IsEmpty;)
                {
                    body += chunk.Length;
                }
                Note(request, body);
                return Nghttp3Response.Text("ok");
            })
            : connection.RunAsync(request =>
            {
                Note(request, request.Body.Length);
                return Nghttp3Response.Text("ok");
            });
        return served;
    }

    private static void AssertCreditedOnce(RecordingQuic quic) => Assert.Equal(quic.Arrived[0].Bytes, Credited(quic));

    private static long Credited(RecordingQuic quic) => quic.Arrived[0].Credited + quic.Credited.GetValueOrDefault(0);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_held")]
    private static extern ref Dictionary<long, (long Held, long Credited)> StreamsPacedToTheirEnd(Nghttp3Connection connection);

    private static void AssertOpen(RecordingQuic quic, Task run)
        => Assert.True(!run.IsCompleted && quic.ClosedWith is null, $"the connection ended: {run.Status}, 0x{quic.ClosedWith:x}");
}
