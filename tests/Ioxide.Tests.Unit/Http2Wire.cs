using System.Buffers.Binary;

namespace Ioxide.Tests;

/// <summary>
/// Frames a test client writes by hand, and what a test reads back out of the server's: its frames'
/// flags, and every reset and GOAWAY. For the RFC 9113 behaviour a well-behaved client rarely shows a
/// server, such as a client's GOAWAY with its own requests in flight.
/// </summary>
internal static class Http2Wire
{
    public const byte Data = 0x0, Headers = 0x1, RstStream = 0x3, Settings = 0x4, GoAway = 0x7, WindowUpdate = 0x8, Continuation = 0x9;
    public const byte EndStream = 0x1, EndHeaders = 0x4;
    public const ushort InitialWindowSize = 0x4;
    public const uint NoError = 0x0, InternalError = 0x2, RefusedStream = 0x7, Cancel = 0x8;

    public static readonly byte[] Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"u8.ToArray();

    // :method GET, :scheme http, :path /, and an :authority, as clients send one.
    public static readonly byte[] GetBlock = [0x82, 0x86, 0x84, 0x01, 9, .. "a.example"u8.ToArray()];

    public static byte[] Frame(byte type, byte flags, int streamId, ReadOnlySpan<byte> payload)
    {
        byte[] frame = new byte[9 + payload.Length];
        frame[0] = (byte)(payload.Length >> 16);
        frame[1] = (byte)(payload.Length >> 8);
        frame[2] = (byte)payload.Length;
        frame[3] = type;
        frame[4] = flags;
        BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(5), streamId);
        payload.CopyTo(frame.AsSpan(9));
        return frame;
    }

    public static byte[] SettingsFrame(params (ushort Id, uint Value)[] settings)
    {
        byte[] payload = new byte[settings.Length * 6];
        for (int i = 0; i < settings.Length; i++)
        {
            BinaryPrimitives.WriteUInt16BigEndian(payload.AsSpan(i * 6), settings[i].Id);
            BinaryPrimitives.WriteUInt32BigEndian(payload.AsSpan((i * 6) + 2), settings[i].Value);
        }
        return Frame(Settings, 0, 0, payload);
    }

    /// <summary>The client preface and its SETTINGS.</summary>
    public static byte[] Open(params (ushort Id, uint Value)[] settings) => [.. Preface, .. SettingsFrame(settings)];

    /// <summary>A GET; without END_STREAM its request stays open, as an upload's does until its body is in.</summary>
    public static byte[] Get(int streamId, bool endStream = true)
        => Frame(Headers, (byte)(EndHeaders | (endStream ? EndStream : 0)), streamId, GetBlock);

    public static byte[] Reset(int streamId, uint error) => Frame(RstStream, 0, streamId, Be32(error));

    public static byte[] Credit(int streamId, int increment) => Frame(WindowUpdate, 0, streamId, Be32((uint)increment));

    public static byte[] GoAwayFrame(int lastStreamId, uint error) => Frame(GoAway, 0, 0, [.. Be32((uint)lastStreamId), .. Be32(error)]);

    private static byte[] Be32(uint value)
    {
        byte[] bytes = new byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(bytes, value);
        return bytes;
    }

    /// <summary>Every RST_STREAM as "RST_STREAM id 0xcode" and every GOAWAY as "GOAWAY last 0xcode", in wire order.</summary>
    public static string Errors(IEnumerable<Frame> frames) => string.Join(", ", frames
        .Where(f => f.Type is RstStream or GoAway)
        .Select(f => f.Type == RstStream
            ? $"RST_STREAM {f.StreamId} 0x{BinaryPrimitives.ReadUInt32BigEndian(f.Payload):x}"
            : $"GOAWAY {BinaryPrimitives.ReadUInt32BigEndian(f.Payload)} 0x{BinaryPrimitives.ReadUInt32BigEndian(f.Payload.AsSpan(4)):x}"));

    /// <summary>The frames of one stream as "HEADERS 0x0, CONTINUATION 0x4, DATA 0x1": what each carried, by its flags.</summary>
    public static string Shape(IEnumerable<Frame> frames, int streamId) => string.Join(", ", frames
        .Where(f => f.StreamId == streamId)
        .Select(f => $"{Name(f.Type)} 0x{f.Flags:x}"));

    private static string Name(byte type) => type switch
    {
        Data => "DATA",
        Headers => "HEADERS",
        RstStream => "RST_STREAM",
        Continuation => "CONTINUATION",
        WindowUpdate => "WINDOW_UPDATE",
        _ => $"type 0x{type:x}",
    };
}
