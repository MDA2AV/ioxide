using System.Buffers;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using ioxide;
using ioxide.http2;

namespace Ioxide.Tests;

/// <summary>
/// MaxConcurrentStreams over a real socket. A flush larger than the socket's buffers leaves in pieces, so the client has the
/// end of one answer, and may open the next stream, while the flush that carries it still runs. Http2StreamLimitTests (Unit)
/// has what the limit holds a client to.
/// </summary>
internal static class Http2StreamLimitWireTests
{
    private const int Limit = 8, Requests = 200, AnswerBytes = 1 << 20;
    private const byte Data = 0x0, Headers = 0x1, RstStream = 0x3, Settings = 0x4, GoAway = 0x7, WindowUpdate = 0x8;

    public static void Register(Runner runner)
    {
        foreach (bool streamed in new[] { false, true })
        {
            runner.Test($"h2 stream limit ({(streamed ? "a body reader and a writer" : "the whole request")}): a client that opens its next stream as soon as an answer has ended, with {Limit} open at MaxConcurrentStreams {Limit}, has all {Requests} answers of 1 MiB", () =>
            {
                byte[] answer = new byte[AnswerBytes];
                int port = TestServer.Start(conn =>
                {
                    var http = new Http2Connection(new TcpConnectionDualPipe(conn), new Http2Options { MaxConcurrentStreams = Limit });
                    return streamed
                        ? http.RunAsync(async (_, _, writer) =>
                        {
                            writer.WriteHeaders(new Http2Response { Status = 200 });
                            writer.Write(answer);
                            await writer.CompleteAsync();
                        })
                        : http.RunAsync(_ => new Http2Response { Status = 200, Body = answer });
                });

                using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true, ReceiveTimeout = 10_000, ReceiveBufferSize = 64 * 1024 };
                socket.Connect(IPAddress.Loopback, port);
                using var stream = new BufferedStream(new NetworkStream(socket), 64 * 1024);

                int next = 1;
                byte[] Get() => Frame(Headers, 0x5, (next += 2) - 2, [0x82, 0x86, 0x84]);

                socket.Send([.. "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8, .. Frame(Settings, 0, 0, [0, 4, 0x7F, 0xFF, 0xFF, 0xFF]),
                    .. Frame(WindowUpdate, 0, 0, [0x7F, 0xFF, 0, 0]), .. Enumerable.Range(0, Limit).SelectMany(_ => Get())]);

                byte[] header = new byte[9];
                byte[] payload = new byte[16 * 1024];
                int answered = 0;
                long bytes = 0;
                while (answered < Requests)
                {
                    stream.ReadExactly(header);
                    int length = (header[0] << 16) | (header[1] << 8) | header[2];
                    stream.ReadExactly(payload.AsSpan(0, length));

                    Assert.True(header[3] is not (RstStream or GoAway),
                        $"after {answered} answers the server sent {(header[3] == GoAway ? "GOAWAY" : "RST_STREAM")} on stream {BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(5))}: {Convert.ToHexString(payload.AsSpan(0, length))}");
                    if (header[3] != Data)
                    {
                        continue;
                    }
                    bytes += length;
                    if ((header[4] & 0x1) != 0 && ++answered + Limit <= Requests)
                    {
                        socket.Send(Get());
                    }
                }
                Assert.Equal((long)Requests * AnswerBytes, bytes);
            });
        }
    }

    private static byte[] Frame(byte type, byte flags, int streamId, byte[] payload) =>
    [
        (byte)(payload.Length >> 16), (byte)(payload.Length >> 8), (byte)payload.Length, type, flags,
        (byte)(streamId >> 24), (byte)(streamId >> 16), (byte)(streamId >> 8), (byte)streamId, .. payload,
    ];
}
