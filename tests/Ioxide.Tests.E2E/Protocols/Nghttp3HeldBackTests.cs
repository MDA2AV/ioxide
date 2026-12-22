using System.Text;
using ioxide;
using ioxide.nghttp3;
using static Ioxide.Tests.H3ErrorCodeTests;
using static Ioxide.Tests.H3FieldSectionTests;

namespace Ioxide.Tests;

/// <summary>
/// With a QPACK dynamic table, HEADERS may refer to entries the peer's encoder stream has yet to bring, and nghttp3 holds
/// what comes behind them until it does. What it holds is not credited, so the peer can send a window of it and no more.
/// </summary>
internal static class Nghttp3HeldBackTests
{
    // The encoder stream: its type, a table of 4096 bytes, and an entry with a literal name.
    private static readonly byte[] Table = [0x02, 0x3F, 0xE1, 0x1F];
    private static readonly byte[] Entry = [0x43, .. "x-a"u8, 0x01, (byte)'v'];
    private const long EncoderStream = 2;

    // Required Insert Count 1, a GET, and the entry it counts. nghttp3 reads the first two bytes and holds the rest back.
    private static readonly byte[] Waiting = [0x02, 0x00, .. Get, 0x80];
    private static readonly int Rest = Waiting.Length - 2;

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
                Assert.Equal((long)(Rest + body.Length), quic.Credited.GetValueOrDefault(0));
                Assert.True(quic.Paced.Contains(0), "what the transport queued while the stream was paced would be credited by nobody");
                Feed(quic, 0, More, fin: true);
                Assert.True(served.SequenceEqual([$"0 x-a=v {10 * Piece + 3}"]), $"the handler was handed: {string.Join(" / ", served)}");
                long credited = quic.Credited[0];
                Assert.True(credited - Rest - body.Length is long more && more >= More.Length - (reader ? 2 : 0) && more <= More.Length, $"{credited - Rest - body.Length} of the {More.Length} bytes after it were credited");
                Event(quic, QuicStreamEvent.Closed);
                Assert.Equal(credited, quic.Credited[0]);
                AssertOpen(quic, run);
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
                        Assert.Equal((long)(Rest + 3 * Piece), quic.Credited.GetValueOrDefault(0));
                    }
                    Event(quic, QuicStreamEvent.Closed);
                    Feed(quic, EncoderStream, Entry, fin: false);

                    Assert.Equal((long)(Rest + 3 * Piece), quic.Credited.GetValueOrDefault(0));
                    Assert.True(served.Count == 0, $"the handler was handed: {string.Join(" / ", served)}");
                    AssertOpen(quic, run);
                }
            });
        }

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
            foreach ((bool atOnce, bool secondComes) in new[] { (true, true), (true, false), (false, true), (false, false) })
            {
                var quic = new RecordingQuic();
                List<string> served = Serve(quic, withReader: false, out Task run);
                byte[] headers = Headers(Waiting, prefixed: true), body = [0x00, 0x03, .. "abc"u8];
                byte[] trailers = [.. Headers([0x03, 0x00, 0x80], prefixed: true), 0x21, 0x40, 0xC8, .. new byte[200]];   // for the next entry, and a reserved frame
                const int BehindTrailers = 1 + 203;   // their last byte, and that frame
                Feed(quic, EncoderStream, Table, fin: false);
                Feed(quic, 0, atOnce ? [.. headers, .. body, .. trailers] : headers, fin: false);
                Assert.Equal(0L, quic.Credited.GetValueOrDefault(0));
                Feed(quic, EncoderStream, Entry, fin: false);
                if (!atOnce)
                {
                    Feed(quic, 0, body, fin: false);
                    Feed(quic, 0, trailers, fin: false);
                }

                long all = Rest + body.Length + trailers.Length;
                Assert.Equal(all - BehindTrailers, quic.Credited.GetValueOrDefault(0));
                if (secondComes)
                {
                    Feed(quic, EncoderStream, Entry, fin: false);
                    Assert.Equal(all, quic.Credited.GetValueOrDefault(0));
                    Feed(quic, 0, [], fin: true);
                    Assert.True(served.SequenceEqual(["0 x-a=v 3"]), $"the handler was handed: {string.Join(" / ", served)}");
                }
                Event(quic, QuicStreamEvent.Closed);
                Assert.Equal(all, quic.Credited.GetValueOrDefault(0));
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
            Assert.Equal((long)(1 + 3 * (Piece + 1 + Varint(Piece).Length)), quic.Credited[0] - before);   // the trailers' last byte and the frames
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

    private static void AssertOpen(RecordingQuic quic, Task run)
        => Assert.True(!run.IsCompleted && quic.ClosedWith is null, $"the connection ended: {run.Status}, 0x{quic.ClosedWith:x}");
}
