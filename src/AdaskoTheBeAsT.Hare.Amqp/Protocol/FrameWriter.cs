using System;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Writes frame headers and the fields that Core has no method for.</summary>
internal static class FrameWriter
{
    /// <summary>The format code of a list whose size and count take one byte each.</summary>
    public const byte List8 = 0xc0;

    /// <summary>The format code of an empty list.</summary>
    public const byte List0 = 0x45;

    /// <summary>The format code of an unsigned integer in its full width.</summary>
    public const byte UInt32 = 0x70;

    public const byte Described = 0x00;
    public const byte SmallULong = 0x53;
    public const byte True = 0x41;
    public const byte False = 0x42;

    private const byte DataOffset = 2;

    /// <summary>Starts a frame. Pass the result to <see cref="End"/>.</summary>
    public static int Begin(
        PooledBufferWriter writer,
        ushort channel,
        byte type = InboundFrame.AmqpType)
    {
        var start = writer.Reserve(sizeof(uint));
        writer.WriteByte(DataOffset);
        writer.WriteByte(type);
        writer.WriteUInt16(channel);
        return start;
    }

    public static void End(
        PooledBufferWriter writer,
        int start) =>
        writer.PatchUInt32(start, (uint)(writer.WrittenCount - start));

    /// <summary>Ends a frame that holds data from the application and may therefore be too large.</summary>
    public static void EndLimited(
        PooledBufferWriter writer,
        int start,
        int maxFrameSize)
    {
        var length = writer.WrittenCount - start;
        if (length > maxFrameSize)
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The arguments need a frame of {length} bytes. The broker accepts at most {maxFrameSize}."));
        }

        End(writer, start);
    }

    /// <summary>Starts a performative. Pass the result to <see cref="AmqpWriter.EndCompound"/>.</summary>
    public static int BeginPerformative(
        PooledBufferWriter writer,
        ulong code)
    {
        AmqpWriter.WriteDescriptor(writer, code);
        return AmqpWriter.BeginList(writer);
    }

    public static void WriteOptionalUInt32(
        PooledBufferWriter writer,
        uint? value)
    {
        if (value is { } number)
        {
            AmqpWriter.WriteUInt32(writer, number);
        }
        else
        {
            AmqpWriter.WriteNull(writer);
        }
    }

    public static void WriteOptionalSymbolMap(
        PooledBufferWriter writer,
        AmqpMap? value)
    {
        if (value is null)
        {
            AmqpWriter.WriteNull(writer);
        }
        else
        {
            AmqpWriter.WriteSymbolKeyedMap(writer, value);
        }
    }

    public static void WriteOptionalSymbols(
        PooledBufferWriter writer,
        string[]? symbols)
    {
        if (symbols is null or { Length: 0 })
        {
            AmqpWriter.WriteNull(writer);
            return;
        }

        var items = new AmqpValue[symbols.Length];
        for (var i = 0; i < symbols.Length; i++)
        {
            items[i] = AmqpValue.FromSymbol(symbols[i]);
        }

        AmqpWriter.WriteValue(writer, AmqpValue.FromArray(items));
    }

    public static void WriteOptionalSymbol(
        PooledBufferWriter writer,
        string? value)
    {
        if (value is null)
        {
            AmqpWriter.WriteNull(writer);
        }
        else
        {
            AmqpWriter.WriteSymbol(writer, value);
        }
    }

    public static void WriteNulls(
        PooledBufferWriter writer,
        int count)
    {
        for (var i = 0; i < count; i++)
        {
            AmqpWriter.WriteNull(writer);
        }
    }
}
