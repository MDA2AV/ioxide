using System.Text;
using ioxide;
using ioxide.http3;
using ioxide.nghttp3;

namespace Ioxide.Tests;

/// <summary>
/// The credit both HTTP/3 stacks give for an upload whose handler takes a body reader: every byte once. One given twice
/// widens the client's window on the connection for good, and one never given narrows it until its uploads stop. Checked on a
/// transport that credits as the engine does: on arrival, unless the stream is paced, and then only what the stack asks for.
/// </summary>
internal static class H3CreditTests
{
    public static void Register(Runner runner)
    {
        foreach (string stack in new[] { "ioxide.http3", "ioxide.nghttp3" })
        {
            runner.Test($"h3 credit ({stack}): every byte of an upload that is read to its end is credited once, trailers in its last packet too", () =>
            {
                var quic = new CreditingQuic();
                _ = Serve(stack, quic, reads: true);
                quic.Deliver(RawH3Client.RequestHeaders("POST"), fin: false);   // on its own, as what comes with it is not paced yet
                quic.Deliver([.. RawH3Client.DataFrameHeader(3000), .. new byte[1000]], fin: false);
                quic.Deliver(new byte[2000], fin: false);
                quic.Deliver(Trailers(), fin: true);
                Assert.Equal(quic.Delivered, quic.Credited);
            });

            runner.Test($"h3 credit ({stack}): every byte of an upload whose handler returned without reading is credited once, those still arriving too", () =>
            {
                var quic = new CreditingQuic();
                _ = Serve(stack, quic, reads: false);
                quic.Deliver(RawH3Client.RequestHeaders("POST"), fin: false);
                quic.Deliver([.. RawH3Client.DataFrameHeader(3000), .. new byte[1000]], fin: false);
                quic.Deliver(new byte[2000], fin: false);
                quic.Deliver(Trailers(), fin: true);
                Assert.Equal(quic.Delivered, quic.Credited);
            });
        }
    }

    private static Task Serve(string stack, QuicConnection quic, bool reads)
        => stack == "ioxide.http3"
            ? new Http3Connection(quic).RunAsync(async (_, body) =>
            {
                while (reads && !(await body.ReadAsync()).IsEmpty) { }
                return new Http3Response { Status = 200 };
            })
            : new Nghttp3Connection(quic).RunAsync(async (_, body) =>
            {
                while (reads && !(await body.ReadAsync()).IsEmpty) { }
                return new Nghttp3Response { Status = 200 };
            });

    // A HEADERS frame of one field, x-trailer, as a literal with a literal name.
    private static byte[] Trailers()
        => [0x01, 2 + 2 + 9 + 1 + 20, 0x00, 0x00, 0x27, 0x02, .. "x-trailer"u8, 20, .. Encoding.ASCII.GetBytes(new string('v', 20))];

    private sealed class CreditingQuic : QuicConnection
    {
        private readonly HashSet<long> _paced = [];
        private long _nextUni = 3;

        public long Delivered { get; private set; }

        public long Credited { get; private set; }

        public CreditingQuic() => NegotiatedProtocol = "h3";

        /// <summary>A packet's worth of the request stream.</summary>
        public void Deliver(ReadOnlySpan<byte> bytes, bool fin)
        {
            Delivered += bytes.Length;
            Credited += _paced.Contains(0) ? 0 : bytes.Length;
            Assert.True(EnqueueStreamData(0, bytes, fin), "the recv ring refused the bytes");
            SignalDataArrived();
        }

        public override void SetStreamPaced(long streamId, bool paced) => _ = paced ? _paced.Add(streamId) : _paced.Remove(streamId);

        public override void ConsumeStreamData(long streamId, long bytes) => Credited += bytes;

        public override long OpenUniStream() => (_nextUni += 4) - 4;

        public override void SendStream(long streamId, ReadOnlySpan<byte> data, bool fin) { }
        public override void OnDatagram(ReadOnlySpan<byte> payload, byte tos) { }
        public override long GetNextTimeout(long nowMs) => long.MaxValue;
        public override void OnTimer(long nowMs) { }
        public override void OnEvicted(QuicEvictReason reason) { }
    }
}
