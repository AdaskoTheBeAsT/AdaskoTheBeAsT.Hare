using System;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>Encodes field tables with the type tags that RabbitMQ uses.</summary>
internal static class FieldTableWriter
{
    /// <summary>The deepest accepted nesting. It keeps a table that contains itself from overflowing the stack.</summary>
    public const int MaximumDepth = 32;

    public static void WriteTable(
        PooledBufferWriter writer,
        AmqpMap? table,
        int depth = 0)
    {
        var start = writer.Reserve(sizeof(uint));
        if (table is not null)
        {
            WriteEntries(writer, table, depth);
        }

        PatchLength(writer, start);
    }

    /// <summary>Writes the entries without the length in front, leaving out one key.</summary>
    public static void WriteEntries(
        PooledBufferWriter writer,
        AmqpMap table,
        int depth,
        string? excludedKey = null)
    {
        CheckDepth(depth);
        foreach (var (key, value) in table)
        {
            if (!key.TryGetString(out var name))
            {
                throw new ArgumentException("The keys of a field table must be strings.", nameof(table));
            }

            if (excludedKey is null
                || !string.Equals(name, excludedKey, StringComparison.Ordinal))
            {
                writer.WriteShortString(name);
                WriteValue(writer, value, depth);
            }
        }
    }

    public static void PatchLength(
        PooledBufferWriter writer,
        int start) =>
        writer.PatchUInt32(start, (uint)(writer.WrittenCount - start - sizeof(uint)));

    public static void WriteValue(
        PooledBufferWriter writer,
        AmqpValue value,
        int depth)
    {
        switch (value.Kind)
        {
            case AmqpValueKind.Null:
                writer.WriteByte((byte)'V');
                break;
            case AmqpValueKind.String or AmqpValueKind.Symbol:
                writer.WriteByte((byte)'S');
                writer.WriteLongString(value.AsString());
                break;
            case AmqpValueKind.Binary:
                writer.WriteByte((byte)'x');
                writer.WriteLongBytes(value.AsBinary().Span);
                break;
            case AmqpValueKind.Map:
                writer.WriteByte((byte)'F');
                WriteTable(writer, value.AsMap(), depth + 1);
                break;
            case AmqpValueKind.List or AmqpValueKind.Array:
                WriteArray(writer, value, depth + 1);
                break;
            default:
                WriteScalar(writer, value);
                break;
        }
    }

    private static void WriteScalar(
        PooledBufferWriter writer,
        AmqpValue value)
    {
        switch (value.Kind)
        {
            case AmqpValueKind.Boolean:
                writer.WriteByte((byte)'t');
                writer.WriteByte(value.AsBoolean() ? (byte)1 : (byte)0);
                break;
            case AmqpValueKind.Single:
                writer.WriteByte((byte)'f');
                writer.WriteUInt32(BitConverter.SingleToUInt32Bits(value.AsSingle()));
                break;
            case AmqpValueKind.Double:
                writer.WriteByte((byte)'d');
                writer.WriteUInt64(BitConverter.DoubleToUInt64Bits(value.AsDouble()));
                break;
            case AmqpValueKind.Timestamp:
                writer.WriteByte((byte)'T');
                writer.WriteInt64(value.AsUnixMilliseconds() / 1000);
                break;
            case AmqpValueKind.Decimal:
                WriteDecimal(writer, value.AsDecimal());
                break;
            default:
                WriteInteger(writer, value);
                break;
        }
    }

    private static void WriteInteger(
        PooledBufferWriter writer,
        AmqpValue value)
    {
        if (!value.TryGetInt64(out var number))
        {
            throw new ArgumentException(
                value.Kind == AmqpValueKind.UInt64
                    ? "AMQP 0-9-1 has no unsigned 64-bit integer, so the value must fit into a signed one."
                    : $"AMQP 0-9-1 field tables have no type for {value.Kind} values.",
                nameof(value));
        }

        switch (value.Kind)
        {
            case AmqpValueKind.Int8:
                writer.WriteByte((byte)'b');
                writer.WriteByte(unchecked((byte)number));
                break;
            case AmqpValueKind.UInt8:
                writer.WriteByte((byte)'B');
                writer.WriteByte((byte)number);
                break;
            case AmqpValueKind.Int16:
                writer.WriteByte((byte)'s');
                writer.WriteInt16((short)number);
                break;
            case AmqpValueKind.UInt16:
                writer.WriteByte((byte)'u');
                writer.WriteUInt16((ushort)number);
                break;
            case AmqpValueKind.Int32:
                writer.WriteByte((byte)'I');
                writer.WriteInt32((int)number);
                break;
            case AmqpValueKind.UInt32:
                writer.WriteByte((byte)'i');
                writer.WriteUInt32((uint)number);
                break;
            default:
                writer.WriteByte((byte)'l');
                writer.WriteInt64(number);
                break;
        }
    }

    private static void WriteDecimal(
        PooledBufferWriter writer,
        decimal value)
    {
        Span<int> bits = stackalloc int[4];
        _ = decimal.GetBits(value, bits);
        var digits = bits[0];
        if (digits < 0
            || bits[1] != 0
            || bits[2] != 0)
        {
            throw new ArgumentException("The digits of a decimal must fit into 31 bits.", nameof(value));
        }

        writer.WriteByte((byte)'D');
        writer.WriteByte(value.Scale);
        writer.WriteInt32(decimal.IsNegative(value) ? -digits : digits);
    }

    private static void WriteArray(
        PooledBufferWriter writer,
        AmqpValue value,
        int depth)
    {
        CheckDepth(depth);
        writer.WriteByte((byte)'A');
        var start = writer.Reserve(sizeof(uint));
        foreach (var item in value.AsList())
        {
            WriteValue(writer, item, depth);
        }

        PatchLength(writer, start);
    }

    private static void CheckDepth(int depth)
    {
        if (depth > MaximumDepth)
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Field tables may be nested at most {MaximumDepth} levels deep."),
                nameof(depth));
        }
    }
}
