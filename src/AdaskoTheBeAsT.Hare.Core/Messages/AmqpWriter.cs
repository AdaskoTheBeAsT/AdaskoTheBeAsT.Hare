using System;
using System.Collections.Generic;
using System.Text;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>Encodes AMQP 1.0 values with the shortest encoding that fits.</summary>
public static class AmqpWriter
{
    private const int CompoundHeaderSize = 8;

    public static void WriteNull(PooledBufferWriter writer) => writer.WriteByte(AmqpFormatCode.Null);

    public static void WriteBoolean(
        PooledBufferWriter writer,
        bool value) =>
        writer.WriteByte(value ? AmqpFormatCode.True : AmqpFormatCode.False);

    public static void WriteUInt8(
        PooledBufferWriter writer,
        byte value)
    {
        writer.WriteByte(AmqpFormatCode.UByte);
        writer.WriteByte(value);
    }

    public static void WriteUInt16(
        PooledBufferWriter writer,
        ushort value)
    {
        writer.WriteByte(AmqpFormatCode.UShort);
        writer.WriteUInt16(value);
    }

    public static void WriteUInt32(
        PooledBufferWriter writer,
        uint value)
    {
        switch (value)
        {
            case 0:
                writer.WriteByte(AmqpFormatCode.UInt0);
                break;
            case <= byte.MaxValue:
                writer.WriteByte(AmqpFormatCode.SmallUInt);
                writer.WriteByte((byte)value);
                break;
            default:
                writer.WriteByte(AmqpFormatCode.UInt);
                writer.WriteUInt32(value);
                break;
        }
    }

    public static void WriteUInt64(
        PooledBufferWriter writer,
        ulong value)
    {
        switch (value)
        {
            case 0:
                writer.WriteByte(AmqpFormatCode.ULong0);
                break;
            case <= byte.MaxValue:
                writer.WriteByte(AmqpFormatCode.SmallULong);
                writer.WriteByte((byte)value);
                break;
            default:
                writer.WriteByte(AmqpFormatCode.ULong);
                writer.WriteUInt64(value);
                break;
        }
    }

    public static void WriteInt32(
        PooledBufferWriter writer,
        int value)
    {
        if (value is >= sbyte.MinValue and <= sbyte.MaxValue)
        {
            writer.WriteByte(AmqpFormatCode.SmallInt);
            writer.WriteByte(unchecked((byte)value));
        }
        else
        {
            writer.WriteByte(AmqpFormatCode.Int);
            writer.WriteInt32(value);
        }
    }

    public static void WriteInt64(
        PooledBufferWriter writer,
        long value)
    {
        if (value is >= sbyte.MinValue and <= sbyte.MaxValue)
        {
            writer.WriteByte(AmqpFormatCode.SmallLong);
            writer.WriteByte(unchecked((byte)value));
        }
        else
        {
            writer.WriteByte(AmqpFormatCode.Long);
            writer.WriteInt64(value);
        }
    }

    public static void WriteTimestamp(
        PooledBufferWriter writer,
        long unixMilliseconds)
    {
        writer.WriteByte(AmqpFormatCode.Timestamp);
        writer.WriteInt64(unixMilliseconds);
    }

    public static void WriteDecimal(
        PooledBufferWriter writer,
        decimal value) =>
        AmqpDecimalCodec.WriteShortest(writer, value);

    public static void WriteGuid(
        PooledBufferWriter writer,
        Guid value)
    {
        writer.WriteByte(AmqpFormatCode.Uuid);
        value.TryWriteBytes(writer.GetSpan(16), bigEndian: true, out var written);
        writer.Advance(written);
    }

    public static void WriteBinary(
        PooledBufferWriter writer,
        ReadOnlySpan<byte> value)
    {
        WriteVariableHeader(writer, AmqpFormatCode.Binary8, AmqpFormatCode.Binary32, value.Length);
        writer.WriteBytes(value);
    }

    /// <summary>Writes a string, or null.</summary>
    public static void WriteString(
        PooledBufferWriter writer,
        string? value) =>
        WriteText(writer, value, AmqpFormatCode.String8, AmqpFormatCode.String32);

    /// <summary>Writes a symbol, or null.</summary>
    public static void WriteSymbol(
        PooledBufferWriter writer,
        string? value) =>
        WriteText(writer, value, AmqpFormatCode.Symbol8, AmqpFormatCode.Symbol32);

    /// <summary>Writes the start of a described type whose descriptor is a number.</summary>
    public static void WriteDescriptor(
        PooledBufferWriter writer,
        ulong code)
    {
        writer.WriteByte(AmqpFormatCode.Described);
        WriteUInt64(writer, code);
    }

    /// <summary>Starts a list. Pass the result to <see cref="EndCompound"/> after the items were written.</summary>
    public static int BeginList(PooledBufferWriter writer)
    {
        writer.WriteByte(AmqpFormatCode.List32);
        return writer.Reserve(CompoundHeaderSize);
    }

    /// <summary>Starts a map. Pass the result to <see cref="EndCompound"/> after the keys and values were written.</summary>
    public static int BeginMap(PooledBufferWriter writer)
    {
        writer.WriteByte(AmqpFormatCode.Map32);
        return writer.Reserve(CompoundHeaderSize);
    }

    /// <summary>Ends a list or a map.</summary>
    /// <param name="writer">The buffer.</param>
    /// <param name="start">The result of the call that started it.</param>
    /// <param name="itemCount">The number of items. In a map every key and every value counts.</param>
    public static void EndCompound(
        PooledBufferWriter writer,
        int start,
        int itemCount)
    {
        writer.PatchUInt32(start, (uint)(writer.WrittenCount - start - sizeof(uint)));
        writer.PatchUInt32(start + sizeof(uint), (uint)itemCount);
    }

    public static void WriteMap(
        PooledBufferWriter writer,
        AmqpMap map) =>
        WriteMapCore(writer, map, symbolKeys: false);

    /// <summary>Writes a map whose text keys are sent as symbols, which annotations require.</summary>
    public static void WriteSymbolKeyedMap(
        PooledBufferWriter writer,
        AmqpMap map) =>
        WriteMapCore(writer, map, symbolKeys: true);

    public static void WriteValue(
        PooledBufferWriter writer,
        AmqpValue value)
    {
        switch (value.Kind)
        {
            case AmqpValueKind.Null:
                WriteNull(writer);
                break;
            case AmqpValueKind.Boolean:
                WriteBoolean(writer, value.AsBoolean());
                break;
            case AmqpValueKind.Binary:
                WriteBinary(writer, value.AsBinary().Span);
                break;
            case AmqpValueKind.String:
                WriteString(writer, value.AsString());
                break;
            case AmqpValueKind.Symbol:
                WriteSymbol(writer, value.AsString());
                break;
            case AmqpValueKind.List:
                WriteList(writer, value);
                break;
            case AmqpValueKind.Array:
                WriteArray(writer, value);
                break;
            case AmqpValueKind.Map:
                WriteMap(writer, value.AsMap());
                break;
            case AmqpValueKind.Described:
                var described = value.AsDescribed();
                writer.WriteByte(AmqpFormatCode.Described);
                WriteValue(writer, described.Descriptor);
                WriteValue(writer, described.Value);
                break;
            default:
                WriteFixedWidth(writer, value);
                break;
        }
    }

    private static void WriteFixedWidth(
        PooledBufferWriter writer,
        AmqpValue value)
    {
        switch (value.Kind)
        {
            case AmqpValueKind.UInt8:
                WriteUInt8(writer, (byte)value.AsInt64());
                break;
            case AmqpValueKind.Int8:
                writer.WriteByte(AmqpFormatCode.Byte);
                writer.WriteByte(unchecked((byte)value.AsInt64()));
                break;
            case AmqpValueKind.UInt16:
                WriteUInt16(writer, (ushort)value.AsInt64());
                break;
            case AmqpValueKind.Int16:
                writer.WriteByte(AmqpFormatCode.Short);
                writer.WriteInt16((short)value.AsInt64());
                break;
            case AmqpValueKind.UInt32:
                WriteUInt32(writer, (uint)value.AsInt64());
                break;
            case AmqpValueKind.Int32:
                WriteInt32(writer, (int)value.AsInt64());
                break;
            case AmqpValueKind.UInt64:
                WriteUInt64(writer, value.AsUInt64());
                break;
            case AmqpValueKind.Int64:
                WriteInt64(writer, value.AsInt64());
                break;
            case AmqpValueKind.Single:
                writer.WriteByte(AmqpFormatCode.Float);
                writer.WriteInt32(BitConverter.SingleToInt32Bits(value.AsSingle()));
                break;
            case AmqpValueKind.Double:
                writer.WriteByte(AmqpFormatCode.Double);
                writer.WriteInt64(BitConverter.DoubleToInt64Bits(value.AsDouble()));
                break;
            case AmqpValueKind.Decimal:
                WriteDecimal(writer, value.AsDecimal());
                break;
            case AmqpValueKind.Char:
                writer.WriteByte(AmqpFormatCode.Char);
                writer.WriteInt32(value.AsRune().Value);
                break;
            case AmqpValueKind.Timestamp:
                WriteTimestamp(writer, value.AsUnixMilliseconds());
                break;
            case AmqpValueKind.Guid:
                WriteGuid(writer, value.AsGuid());
                break;
            default:
                throw new ArgumentException(
                    $"A value of kind {value.Kind} cannot be sent over AMQP 1.0.",
                    nameof(value));
        }
    }

    private static void WriteList(
        PooledBufferWriter writer,
        AmqpValue value)
    {
        var items = value.AsList();
        if (items.Count == 0)
        {
            writer.WriteByte(AmqpFormatCode.List0);
            return;
        }

        var start = BeginList(writer);
        foreach (var item in items)
        {
            WriteValue(writer, item);
        }

        EndCompound(writer, start, items.Count);
    }

    private static void WriteArray(
        PooledBufferWriter writer,
        AmqpValue value)
    {
        writer.WriteByte(AmqpFormatCode.Array32);
        WriteArrayPayload(writer, value);
    }

    private static void WriteArrayPayload(
        PooledBufferWriter writer,
        AmqpValue value)
    {
        var items = value.AsList();
        var start = writer.Reserve(CompoundHeaderSize);
        if (items.Count == 0)
        {
            writer.WriteByte(AmqpFormatCode.Null);
        }
        else
        {
            var kind = items[0].Kind;
            if (kind == AmqpValueKind.List
                && AreAllEmptyLists(items))
            {
                writer.WriteByte(AmqpFormatCode.List0);
            }
            else
            {
                writer.WriteByte(GetArrayElementCode(kind));
                foreach (var item in items)
                {
                    WriteArrayElement(writer, kind, item);
                }
            }
        }

        EndCompound(writer, start, items.Count);
    }

    private static bool AreAllEmptyLists(IReadOnlyList<AmqpValue> items)
    {
        for (var i = 0; i < items.Count; i++)
        {
            if (items[i].AsList().Count != 0)
            {
                return false;
            }
        }

        return true;
    }

    private static byte GetArrayElementCode(AmqpValueKind kind) =>
        kind switch
        {
            AmqpValueKind.Null => AmqpFormatCode.Null,
            AmqpValueKind.Boolean => AmqpFormatCode.Boolean,
            AmqpValueKind.UInt8 => AmqpFormatCode.UByte,
            AmqpValueKind.Int8 => AmqpFormatCode.Byte,
            AmqpValueKind.UInt16 => AmqpFormatCode.UShort,
            AmqpValueKind.Int16 => AmqpFormatCode.Short,
            AmqpValueKind.UInt32 => AmqpFormatCode.UInt,
            AmqpValueKind.Int32 => AmqpFormatCode.Int,
            AmqpValueKind.UInt64 => AmqpFormatCode.ULong,
            AmqpValueKind.Int64 => AmqpFormatCode.Long,
            AmqpValueKind.Single => AmqpFormatCode.Float,
            AmqpValueKind.Double => AmqpFormatCode.Double,
            AmqpValueKind.Decimal => AmqpFormatCode.Decimal128,
            AmqpValueKind.Char => AmqpFormatCode.Char,
            AmqpValueKind.Timestamp => AmqpFormatCode.Timestamp,
            AmqpValueKind.Guid => AmqpFormatCode.Uuid,
            AmqpValueKind.Binary => AmqpFormatCode.Binary32,
            AmqpValueKind.String => AmqpFormatCode.String32,
            AmqpValueKind.Symbol => AmqpFormatCode.Symbol32,
            AmqpValueKind.List => AmqpFormatCode.List32,
            AmqpValueKind.Map => AmqpFormatCode.Map32,
            AmqpValueKind.Array => AmqpFormatCode.Array32,
            _ => throw new ArgumentException($"An array of kind {kind} cannot be sent over AMQP 1.0.", nameof(kind)),
        };

    private static void WriteArrayElement(
        PooledBufferWriter writer,
        AmqpValueKind kind,
        AmqpValue item)
    {
        if (TryWriteNumericArrayElement(writer, kind, item))
        {
            return;
        }

        switch (kind)
        {
            case AmqpValueKind.Null:
                break;
            case AmqpValueKind.Boolean:
                writer.WriteByte(item.AsBoolean() ? (byte)1 : (byte)0);
                break;
            case AmqpValueKind.Char:
                writer.WriteInt32(item.AsRune().Value);
                break;
            case AmqpValueKind.Timestamp:
                writer.WriteInt64(item.AsUnixMilliseconds());
                break;
            case AmqpValueKind.Guid:
                item.AsGuid().TryWriteBytes(writer.GetSpan(16), bigEndian: true, out var written);
                writer.Advance(written);
                break;
            case AmqpValueKind.Binary:
                var data = item.AsBinary().Span;
                writer.WriteUInt32((uint)data.Length);
                writer.WriteBytes(data);
                break;
            case AmqpValueKind.List:
                WriteListPayload(writer, item);
                break;
            case AmqpValueKind.Map:
                WriteMapPayload(writer, item.AsMap(), symbolKeys: false);
                break;
            case AmqpValueKind.Array:
                WriteArrayPayload(writer, item);
                break;
            default:
                var text = item.AsString();
                var length = Encoding.UTF8.GetByteCount(text);
                writer.WriteUInt32((uint)length);
                writer.Advance(Encoding.UTF8.GetBytes(text, writer.GetSpan(length)));
                break;
        }
    }

    private static bool TryWriteNumericArrayElement(
        PooledBufferWriter writer,
        AmqpValueKind kind,
        AmqpValue item)
    {
        switch (kind)
        {
            case AmqpValueKind.UInt8:
                writer.WriteByte((byte)item.AsInt64());
                return true;
            case AmqpValueKind.Int8:
                writer.WriteByte(unchecked((byte)item.AsInt64()));
                return true;
            case AmqpValueKind.UInt16:
                writer.WriteUInt16((ushort)item.AsInt64());
                return true;
            case AmqpValueKind.Int16:
                writer.WriteInt16((short)item.AsInt64());
                return true;
            case AmqpValueKind.UInt32:
                writer.WriteUInt32((uint)item.AsInt64());
                return true;
            case AmqpValueKind.Int32:
                writer.WriteInt32((int)item.AsInt64());
                return true;
            case AmqpValueKind.UInt64:
                writer.WriteUInt64(item.AsUInt64());
                return true;
            case AmqpValueKind.Int64:
                writer.WriteInt64(item.AsInt64());
                return true;
            case AmqpValueKind.Single:
                writer.WriteInt32(BitConverter.SingleToInt32Bits(item.AsSingle()));
                return true;
            case AmqpValueKind.Double:
                writer.WriteInt64(BitConverter.DoubleToInt64Bits(item.AsDouble()));
                return true;
            case AmqpValueKind.Decimal:
                AmqpDecimalCodec.WriteDecimal128Payload(writer, item.AsDecimal());
                return true;
            default:
                return false;
        }
    }

    private static void WriteListPayload(
        PooledBufferWriter writer,
        AmqpValue value)
    {
        var items = value.AsList();
        var start = writer.Reserve(CompoundHeaderSize);
        foreach (var element in items)
        {
            WriteValue(writer, element);
        }

        EndCompound(writer, start, items.Count);
    }

    private static void WriteMapPayload(
        PooledBufferWriter writer,
        AmqpMap map,
        bool symbolKeys)
    {
        ArgumentNullException.ThrowIfNull(map);
        var start = writer.Reserve(CompoundHeaderSize);
        foreach (var (key, value) in map)
        {
            if (symbolKeys && key.Kind == AmqpValueKind.String)
            {
                WriteSymbol(writer, key.AsString());
            }
            else
            {
                WriteValue(writer, key);
            }

            WriteValue(writer, value);
        }

        EndCompound(writer, start, map.Count * 2);
    }

    private static void WriteMapCore(
        PooledBufferWriter writer,
        AmqpMap map,
        bool symbolKeys)
    {
        ArgumentNullException.ThrowIfNull(map);
        writer.WriteByte(AmqpFormatCode.Map32);
        WriteMapPayload(writer, map, symbolKeys);
    }

    private static void WriteText(
        PooledBufferWriter writer,
        string? value,
        byte shortCode,
        byte longCode)
    {
        if (value is null)
        {
            WriteNull(writer);
            return;
        }

        // Three bytes per UTF-16 unit is the most UTF-8 can need, so short texts are encoded without counting first.
        if (value.Length <= byte.MaxValue / 3)
        {
            writer.WriteByte(shortCode);
            var lengthPosition = writer.Reserve(1);
            var written = Encoding.UTF8.GetBytes(value, writer.GetSpan(value.Length * 3));
            writer.Advance(written);
            writer.PatchByte(lengthPosition, (byte)written);
            return;
        }

        var length = Encoding.UTF8.GetByteCount(value);
        WriteVariableHeader(writer, shortCode, longCode, length);
        writer.Advance(Encoding.UTF8.GetBytes(value, writer.GetSpan(length)));
    }

    private static void WriteVariableHeader(
        PooledBufferWriter writer,
        byte shortCode,
        byte longCode,
        int length)
    {
        if (length <= byte.MaxValue)
        {
            writer.WriteByte(shortCode);
            writer.WriteByte((byte)length);
        }
        else
        {
            writer.WriteByte(longCode);
            writer.WriteUInt32((uint)length);
        }
    }
}
