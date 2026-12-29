using System;
using System.Collections.Generic;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>Decodes field tables with the type tags that RabbitMQ uses.</summary>
internal static class FieldTableReader
{
    private const int MaximumDecimalScale = 28;

    public static AmqpMap ReadTable(
        ref WireReader reader,
        int depth = 0)
    {
        CheckDepth(depth);
        var entries = new WireReader(reader.ReadLongBytes());
        var table = new AmqpMap();
        while (!entries.IsEmpty)
        {
            var key = AmqpValue.FromString(entries.ReadShortString());
            table.Add(key, ReadValue(ref entries, depth));
        }

        return table;
    }

    private static AmqpValue ReadValue(
        ref WireReader reader,
        int depth)
    {
        var tag = reader.ReadByte();
        return tag switch
        {
            (byte)'t' => AmqpValue.FromBoolean(reader.ReadByte() != 0),
            (byte)'b' => AmqpValue.FromSByte(unchecked((sbyte)reader.ReadByte())),
            (byte)'B' => AmqpValue.FromByte(reader.ReadByte()),
            (byte)'s' => AmqpValue.FromInt16(unchecked((short)reader.ReadUInt16())),
            (byte)'u' => AmqpValue.FromUInt16(reader.ReadUInt16()),
            (byte)'I' => AmqpValue.FromInt32(unchecked((int)reader.ReadUInt32())),
            (byte)'i' => AmqpValue.FromUInt32(reader.ReadUInt32()),
            (byte)'l' or (byte)'L' => AmqpValue.FromInt64(unchecked((long)reader.ReadUInt64())),
            (byte)'f' => AmqpValue.FromSingle(BitConverter.UInt32BitsToSingle(reader.ReadUInt32())),
            (byte)'d' => AmqpValue.FromDouble(BitConverter.UInt64BitsToDouble(reader.ReadUInt64())),
            (byte)'D' => ReadDecimal(ref reader),
            (byte)'S' => AmqpValue.FromString(reader.ReadLongString()),
            (byte)'x' => AmqpValue.FromBytes(reader.ReadLongBytes().ToArray()),
            (byte)'T' => ReadTimestamp(ref reader),
            (byte)'A' => ReadArray(ref reader, depth + 1),
            (byte)'F' => AmqpValue.FromMap(ReadTable(ref reader, depth + 1)),
            (byte)'V' => AmqpValue.Null,
            _ => throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker sent a field with the unknown type tag 0x{tag:X2}.")),
        };
    }

    private static AmqpValue ReadArray(
        ref WireReader reader,
        int depth)
    {
        CheckDepth(depth);
        var items = new WireReader(reader.ReadLongBytes());
        var values = new List<AmqpValue>();
        while (!items.IsEmpty)
        {
            values.Add(ReadValue(ref items, depth));
        }

        // The items of a field array can have different types, which AmqpValue calls a list.
        return AmqpValue.FromList([.. values]);
    }

    private static AmqpValue ReadTimestamp(ref WireReader reader)
    {
        // Some publishers send milliseconds here, or anything else. The broker accepts it, so it must not fail.
        var seconds = unchecked((long)reader.ReadUInt64());
        return AmqpValue.FromUnixMilliseconds(Math.Clamp(seconds, long.MinValue / 1000, long.MaxValue / 1000) * 1000);
    }

    private static AmqpValue ReadDecimal(ref WireReader reader)
    {
        var scale = reader.ReadByte();
        long digits = unchecked((int)reader.ReadUInt32());

        // A decimal has at most 28 places, so the digits behind them are dropped.
        while (scale > MaximumDecimalScale)
        {
            digits /= 10;
            scale--;
        }

        return AmqpValue.FromDecimal(new decimal(unchecked((int)Math.Abs(digits)), 0, 0, digits < 0, scale));
    }

    private static void CheckDepth(int depth)
    {
        if (depth > FieldTableWriter.MaximumDepth)
        {
            throw new HareProtocolException("The broker sent a field table with too many nested levels.");
        }
    }
}
