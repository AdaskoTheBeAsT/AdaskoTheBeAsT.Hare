using System;
using System.Text;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>Writes the elementary types and the frame envelope.</summary>
internal static class WireWriterExtensions
{
    private const int SizePosition = 3;

    /// <summary>Starts a frame and returns its position for <see cref="EndFrame"/>.</summary>
    public static int BeginFrame(
        this PooledBufferWriter writer,
        byte type,
        ushort channel)
    {
        var start = writer.WrittenCount;
        writer.WriteByte(type);
        writer.WriteUInt16(channel);
        writer.WriteUInt32(0);
        return start;
    }

    public static int BeginMethod(
        this PooledBufferWriter writer,
        ushort channel,
        uint method)
    {
        var start = writer.BeginFrame(FrameTypes.Method, channel);
        writer.WriteUInt32(method);
        return start;
    }

    /// <summary>Fills in the size and closes the frame.</summary>
    public static void EndFrame(
        this PooledBufferWriter writer,
        int start)
    {
        writer.PatchUInt32(start + SizePosition, (uint)(writer.WrittenCount - start - FrameTypes.HeaderSize));
        writer.WriteByte(FrameTypes.End);
    }

    /// <summary>Writes up to eight flags into one octet, the first one in the lowest bit.</summary>
    public static void WriteBits(
        this PooledBufferWriter writer,
        params ReadOnlySpan<bool> bits)
    {
        var octet = 0;
        for (var i = 0; i < bits.Length; i++)
        {
            octet |= bits[i] ? 1 << i : 0;
        }

        writer.WriteByte((byte)octet);
    }

    public static void WriteShortString(
        this PooledBufferWriter writer,
        string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        var span = writer.GetSpan(1 + byte.MaxValue);
        if (!Encoding.UTF8.TryGetBytes(value, span.Slice(1, byte.MaxValue), out var length))
        {
            throw new ArgumentException("A name or a short text may have at most 255 bytes in UTF-8.", nameof(value));
        }

        span[0] = (byte)length;
        writer.Advance(1 + length);
    }

    public static void WriteLongString(
        this PooledBufferWriter writer,
        string value)
    {
        var length = Encoding.UTF8.GetByteCount(value);
        writer.WriteUInt32((uint)length);
        Encoding.UTF8.GetBytes(value, writer.GetSpan(length));
        writer.Advance(length);
    }

    public static void WriteLongBytes(
        this PooledBufferWriter writer,
        ReadOnlySpan<byte> value)
    {
        writer.WriteUInt32((uint)value.Length);
        writer.WriteBytes(value);
    }
}
