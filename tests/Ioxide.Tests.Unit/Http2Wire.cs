using System.Buffers.Binary;

namespace Ioxide.Tests;

/// <summary>
/// What the GOAWAY tests need beyond the frames Http2FlowControlTests writes and the errors
/// Http2ControlFrameTests.Errors reads: a client's GOAWAY, and a stream's frames by their flags.
/// </summary>
internal static class Http2Wire
{
    public const byte Data = 0x0, Headers = 0x1, RstStream = 0x3, GoAway = 0x7, WindowUpdate = 0x8, Continuation = 0x9;
    public const byte EndStream = 0x1, EndHeaders = 0x4;
    public const uint NoError = 0x0;

    /// <summary>A GOAWAY: its last stream id, its error code, and any debug data after them.</summary>
    public static byte[] GoAwayFrame(int lastStreamId, uint error, ReadOnlySpan<byte> debugData = default)
    {
        byte[] payload = new byte[8 + debugData.Length];
        BinaryPrimitives.WriteInt32BigEndian(payload, lastStreamId);
        BinaryPrimitives.WriteUInt32BigEndian(payload.AsSpan(4), error);
        debugData.CopyTo(payload.AsSpan(8));
        return Http2FlowControlTests.FrameBytes(GoAway, 0, 0, payload);
    }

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
