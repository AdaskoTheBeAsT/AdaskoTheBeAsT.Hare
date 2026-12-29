using System;
using System.Collections.Generic;
using System.Text;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Writes the field types of the protocol.</summary>
internal static class StreamFrameWriter
{
    public const int SizeFieldLength = 4;

    /// <summary>Writes the header and returns the start of the frame, which <see cref="End"/> needs.</summary>
    public static int Begin(
        PooledBufferWriter writer,
        ushort key,
        ushort version = 1)
    {
        var start = writer.Reserve(SizeFieldLength);
        writer.WriteUInt16(key);
        writer.WriteUInt16(version);
        return start;
    }

    public static void End(
        PooledBufferWriter writer,
        int start) =>
        writer.PatchUInt32(start, (uint)(writer.WrittenCount - start - SizeFieldLength));

    public static void WriteString(
        PooledBufferWriter writer,
        string? value)
    {
        if (value is null)
        {
            writer.WriteInt16(-1);
            return;
        }

        var length = Encoding.UTF8.GetByteCount(value);
        if (length > short.MaxValue)
        {
            throw new ArgumentException(
                "A string of the Streams protocol can have at most 32767 bytes.",
                nameof(value));
        }

        writer.WriteInt16((short)length);
        Encoding.UTF8.GetBytes(value, writer.GetSpan(length));
        writer.Advance(length);
    }

    public static void WriteStringArray(
        PooledBufferWriter writer,
        IReadOnlyCollection<string> values)
    {
        writer.WriteInt32(values.Count);
        foreach (var value in values)
        {
            WriteString(writer, value);
        }
    }

    public static void WriteStringMap(
        PooledBufferWriter writer,
        IReadOnlyCollection<KeyValuePair<string, string>> map)
    {
        writer.WriteInt32(map.Count);
        foreach (var (key, value) in map)
        {
            WriteString(writer, key);
            WriteString(writer, value);
        }
    }
}
