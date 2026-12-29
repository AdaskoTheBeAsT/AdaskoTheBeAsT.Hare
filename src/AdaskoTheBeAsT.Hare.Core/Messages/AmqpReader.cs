using System;
using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using System.Text;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>
/// Decodes AMQP 1.0 values from a span. Nested values are read through a reader that is limited to their declared
/// length. Every malformed input throws <see cref="HareProtocolException"/>.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public ref struct AmqpReader
{
    private const int MaximumDepth = 32;
    private const int MaximumEmptyArrayElements = 65536;

    private readonly ReadOnlySpan<byte> _data;
    private readonly int _depth;
    private int _position;

    public AmqpReader(ReadOnlySpan<byte> data)
        : this(data, depth: 0)
    {
    }

    private AmqpReader(
        ReadOnlySpan<byte> data,
        int depth)
    {
        if (depth > MaximumDepth)
        {
            throw new HareProtocolException("AMQP values are nested too deeply.");
        }

        _data = data;
        _depth = depth;
        _position = 0;
    }

    public readonly int Position => _position;

    public readonly bool IsAtEnd => _position >= _data.Length;

    private readonly int Remaining => _data.Length - _position;

    /// <summary>Consumes a null. Returns <see langword="false"/>, without moving, when the next value is not null.</summary>
    public bool TryReadNull()
    {
        if (Peek() != AmqpFormatCode.Null)
        {
            return false;
        }

        _position++;
        return true;
    }

    /// <summary>Reads the descriptor of a described type. A symbolic descriptor returns its known numeric code.</summary>
    public ulong ReadDescriptor()
    {
        if (ReadRawByte() != AmqpFormatCode.Described)
        {
            throw new HareProtocolException("An AMQP descriptor was expected.");
        }

        return Peek() is AmqpFormatCode.Symbol8 or AmqpFormatCode.Symbol32
            ? AmqpDescriptors.FromSymbol(ReadTextBytes())
            : ReadUInt64();
    }

    public bool ReadBoolean()
    {
        var code = ReadRawByte();
        return code switch
        {
            AmqpFormatCode.True => true,
            AmqpFormatCode.False => false,
            AmqpFormatCode.Boolean => ReadRawByte() != 0,
            _ => throw Unexpected(code, "boolean"),
        };
    }

    public byte ReadUInt8()
    {
        var code = ReadRawByte();
        return code == AmqpFormatCode.UByte ? ReadRawByte() : throw Unexpected(code, "ubyte");
    }

    public ushort ReadUInt16()
    {
        var code = ReadRawByte();
        return code == AmqpFormatCode.UShort
            ? BinaryPrimitives.ReadUInt16BigEndian(Take(sizeof(ushort)))
            : throw Unexpected(code, "ushort");
    }

    public uint ReadUInt32()
    {
        var code = ReadRawByte();
        return code switch
        {
            AmqpFormatCode.UInt0 => 0,
            AmqpFormatCode.SmallUInt => ReadRawByte(),
            AmqpFormatCode.UInt => BinaryPrimitives.ReadUInt32BigEndian(Take(sizeof(uint))),
            _ => throw Unexpected(code, "uint"),
        };
    }

    public ulong ReadUInt64()
    {
        var code = ReadRawByte();
        return code switch
        {
            AmqpFormatCode.ULong0 => 0,
            AmqpFormatCode.SmallULong => ReadRawByte(),
            AmqpFormatCode.ULong => BinaryPrimitives.ReadUInt64BigEndian(Take(sizeof(ulong))),
            _ => throw Unexpected(code, "ulong"),
        };
    }

    public long ReadTimestamp()
    {
        var code = ReadRawByte();
        return code == AmqpFormatCode.Timestamp
            ? BinaryPrimitives.ReadInt64BigEndian(Take(sizeof(long)))
            : throw Unexpected(code, "timestamp");
    }

    public decimal ReadDecimal()
    {
        var code = ReadRawByte();
        return code switch
        {
            AmqpFormatCode.Decimal32 => AmqpDecimalCodec.ReadDecimal32(Take(4)),
            AmqpFormatCode.Decimal64 => AmqpDecimalCodec.ReadDecimal64(Take(8)),
            AmqpFormatCode.Decimal128 => AmqpDecimalCodec.ReadDecimal128(Take(16)),
            _ => throw Unexpected(code, "decimal"),
        };
    }

    public ReadOnlySpan<byte> ReadBinary()
    {
        var code = ReadRawByte();
        return code switch
        {
            AmqpFormatCode.Binary8 => Take(ReadRawByte()),
            AmqpFormatCode.Binary32 => Take(ReadLength()),
            _ => throw Unexpected(code, "binary"),
        };
    }

    /// <summary>Reads a string or a symbol, or null.</summary>
    public string? ReadText() => TryReadNull() ? null : DecodeText(ReadTextBytes());

    /// <summary>Reads the bytes of a string or a symbol without decoding them.</summary>
    public ReadOnlySpan<byte> ReadTextBytes()
    {
        var code = ReadRawByte();
        return code switch
        {
            AmqpFormatCode.String8 or AmqpFormatCode.Symbol8 => Take(ReadRawByte()),
            AmqpFormatCode.String32 or AmqpFormatCode.Symbol32 => Take(ReadLength()),
            _ => throw Unexpected(code, "string"),
        };
    }

    /// <summary>Returns a reader for the items of a list and moves past the list.</summary>
    [SuppressMessage("Style", "IDE0010:Add missing cases", Justification = "The default reports the rest.")]
    public AmqpReader ReadList(out int count)
    {
        var code = ReadRawByte();
        switch (code)
        {
            case AmqpFormatCode.List0:
                count = 0;
                return new AmqpReader([], _depth + 1);
            case AmqpFormatCode.List8:
                return ReadCompound(isWide: false, out count);
            case AmqpFormatCode.List32:
                return ReadCompound(isWide: true, out count);
            default:
                throw Unexpected(code, "list");
        }
    }

    /// <summary>Returns a reader for the keys and values of a map and moves past the map.</summary>
    public AmqpReader ReadMap(out int pairCount)
    {
        var code = ReadRawByte();
        if (code is not AmqpFormatCode.Map8 and not AmqpFormatCode.Map32)
        {
            throw Unexpected(code, "map");
        }

        var items = ReadCompound(code == AmqpFormatCode.Map32, out var count);
        if ((count & 1) != 0)
        {
            throw new HareProtocolException("An AMQP map has a key without a value.");
        }

        pairCount = count / 2;
        return items;
    }

    public AmqpMap ReadMapValue()
    {
        var items = ReadMap(out var pairCount);
        var map = new AmqpMap(pairCount);
        for (var i = 0; i < pairCount; i++)
        {
            var key = items.ReadValue();
            map.Add(key, items.ReadValue());
        }

        return map;
    }

    /// <summary>Moves past one value of any type without decoding it.</summary>
    public void Skip()
    {
        // A described type is its descriptor followed by its value. Counting instead of recursing keeps hostile input
        // from using up the stack.
        var pending = 1;
        while (pending > 0)
        {
            var code = ReadRawByte();
            if (code == AmqpFormatCode.Described)
            {
                pending++;
                continue;
            }

            _ = Take(GetPayloadLength(code));
            pending--;
        }
    }

    public AmqpValue ReadValue()
    {
        var code = Peek();
        switch (code)
        {
            case AmqpFormatCode.Described:
                _position++;
                var nested = new AmqpReader(_data[_position..], _depth + 1);
                var descriptor = nested.ReadValue();
                var value = nested.ReadValue();
                _position += nested._position;
                return AmqpValue.FromDescribed(new AmqpDescribed(descriptor, value));
            case AmqpFormatCode.List0 or AmqpFormatCode.List8 or AmqpFormatCode.List32:
                return ReadListValue();
            case AmqpFormatCode.Map8 or AmqpFormatCode.Map32:
                return AmqpValue.FromMap(ReadMapValue());
            case AmqpFormatCode.Array8 or AmqpFormatCode.Array32:
                return ReadArrayValue();
            default:
                _position++;
                return ReadPrimitive(code);
        }
    }

    /// <summary>Reads a list. Any other type is an error.</summary>
    internal AmqpValue ReadListValue()
    {
        var items = ReadList(out var count);
        var values = count == 0 ? [] : new AmqpValue[count];
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = items.ReadValue();
        }

        return AmqpValue.FromList(values);
    }

    private static string DecodeText(ReadOnlySpan<byte> utf8) => Encoding.UTF8.GetString(utf8);

    private static AmqpValue ToSymbol(ReadOnlySpan<byte> ascii) =>
        AmqpValue.FromSymbol(Encoding.ASCII.GetString(ascii));

    private static HareProtocolException Unexpected(
        byte code,
        string expected) =>
        new($"The AMQP format code 0x{code:x2} is not valid for {expected}.");

    private static bool IsZeroWidthCode(byte code) =>
        code is AmqpFormatCode.Null
            or AmqpFormatCode.True
            or AmqpFormatCode.False
            or AmqpFormatCode.UInt0
            or AmqpFormatCode.ULong0
            or AmqpFormatCode.List0;

    private AmqpValue ReadArrayValue() => ReadArrayPayload(ReadRawByte() == AmqpFormatCode.Array32);

    private AmqpValue ReadArrayPayload(bool isWide)
    {
        var size = isWide ? ReadLength() : ReadRawByte();
        var items = new AmqpReader(Take(size), _depth + 1);
        var count = isWide ? items.ReadLength() : items.ReadRawByte();
        var code = items.ReadRawByte();
        if (code == AmqpFormatCode.Described)
        {
            // The descriptor applies to every element. No RabbitMQ message uses it, so only the elements are kept.
            items.Skip();
            code = items.ReadRawByte();
        }

        var maxCount = IsZeroWidthCode(code) ? MaximumEmptyArrayElements : items.Remaining;
        if (count > maxCount)
        {
            throw new HareProtocolException("An AMQP array is longer than its content.");
        }

        var values = count == 0 ? [] : new AmqpValue[count];
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = items.ReadArrayElement(code);
        }

        return AmqpValue.FromArray(values);
    }

    private AmqpValue ReadArrayElement(byte code) =>
        code switch
        {
            AmqpFormatCode.List0 => AmqpValue.FromList(),
            AmqpFormatCode.List8 => ReadListItems(isWide: false),
            AmqpFormatCode.List32 => ReadListItems(isWide: true),
            AmqpFormatCode.Map8 => AmqpValue.FromMap(ReadMapItems(isWide: false)),
            AmqpFormatCode.Map32 => AmqpValue.FromMap(ReadMapItems(isWide: true)),
            AmqpFormatCode.Array8 => ReadArrayPayload(isWide: false),
            AmqpFormatCode.Array32 => ReadArrayPayload(isWide: true),
            _ => ReadPrimitive(code),
        };

    private AmqpValue ReadListItems(bool isWide)
    {
        var items = ReadCompound(isWide, out var count);
        var values = count == 0 ? [] : new AmqpValue[count];
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = items.ReadValue();
        }

        return AmqpValue.FromList(values);
    }

    private AmqpMap ReadMapItems(bool isWide)
    {
        var items = ReadCompound(isWide, out var count);
        if ((count & 1) != 0)
        {
            throw new HareProtocolException("An AMQP map has a key without a value.");
        }

        var pairCount = count / 2;
        var map = new AmqpMap(pairCount);
        for (var i = 0; i < pairCount; i++)
        {
            var key = items.ReadValue();
            map.Add(key, items.ReadValue());
        }

        return map;
    }

    private AmqpValue ReadPrimitive(byte code) =>
        code switch
        {
            AmqpFormatCode.Null => default,
            AmqpFormatCode.True => true,
            AmqpFormatCode.False => false,
            AmqpFormatCode.Boolean => ReadRawByte() != 0,
            AmqpFormatCode.UByte => ReadRawByte(),
            AmqpFormatCode.Byte => unchecked((sbyte)ReadRawByte()),
            AmqpFormatCode.UShort => BinaryPrimitives.ReadUInt16BigEndian(Take(sizeof(ushort))),
            AmqpFormatCode.Short => BinaryPrimitives.ReadInt16BigEndian(Take(sizeof(short))),
            AmqpFormatCode.UInt0 => 0U,
            AmqpFormatCode.SmallUInt => (uint)ReadRawByte(),
            AmqpFormatCode.UInt => BinaryPrimitives.ReadUInt32BigEndian(Take(sizeof(uint))),
            AmqpFormatCode.SmallInt => (int)unchecked((sbyte)ReadRawByte()),
            AmqpFormatCode.Int => BinaryPrimitives.ReadInt32BigEndian(Take(sizeof(int))),
            AmqpFormatCode.ULong0 => 0UL,
            AmqpFormatCode.SmallULong => (ulong)ReadRawByte(),
            AmqpFormatCode.ULong => BinaryPrimitives.ReadUInt64BigEndian(Take(sizeof(ulong))),
            AmqpFormatCode.SmallLong => (long)unchecked((sbyte)ReadRawByte()),
            AmqpFormatCode.Long => BinaryPrimitives.ReadInt64BigEndian(Take(sizeof(long))),
            AmqpFormatCode.Float => BitConverter.Int32BitsToSingle(
                BinaryPrimitives.ReadInt32BigEndian(Take(sizeof(int)))),
            AmqpFormatCode.Double => BitConverter.Int64BitsToDouble(
                BinaryPrimitives.ReadInt64BigEndian(Take(sizeof(long)))),
            AmqpFormatCode.Decimal32 => AmqpDecimalCodec.ReadDecimal32(Take(4)),
            AmqpFormatCode.Decimal64 => AmqpDecimalCodec.ReadDecimal64(Take(8)),
            AmqpFormatCode.Decimal128 => AmqpDecimalCodec.ReadDecimal128(Take(16)),
            AmqpFormatCode.Char => ReadRune(),
            AmqpFormatCode.Timestamp => AmqpValue.FromUnixMilliseconds(
                BinaryPrimitives.ReadInt64BigEndian(Take(sizeof(long)))),
            AmqpFormatCode.Uuid => new Guid(Take(16), bigEndian: true),
            AmqpFormatCode.Binary8 => Take(ReadRawByte()).ToArray(),
            AmqpFormatCode.Binary32 => Take(ReadLength()).ToArray(),
            AmqpFormatCode.String8 => DecodeText(Take(ReadRawByte())),
            AmqpFormatCode.String32 => DecodeText(Take(ReadLength())),
            AmqpFormatCode.Symbol8 => ToSymbol(Take(ReadRawByte())),
            AmqpFormatCode.Symbol32 => ToSymbol(Take(ReadLength())),
            _ => throw new HareProtocolException($"The AMQP format code 0x{code:x2} is not supported."),
        };

    private AmqpValue ReadRune()
    {
        var scalar = BinaryPrimitives.ReadInt32BigEndian(Take(sizeof(int)));
        return Rune.IsValid(scalar)
            ? AmqpValue.FromRune(new Rune(scalar))
            : throw new HareProtocolException("An AMQP char is not a Unicode character.");
    }

    private AmqpReader ReadCompound(
        bool isWide,
        out int count)
    {
        var size = isWide ? ReadLength() : ReadRawByte();
        var items = new AmqpReader(Take(size), _depth + 1);
        count = isWide ? items.ReadLength() : items.ReadRawByte();
        if (count > items.Remaining)
        {
            // Every item needs at least one byte.
            throw new HareProtocolException("An AMQP list or map is longer than its content.");
        }

        return items;
    }

    private int GetPayloadLength(byte code) =>
        (code >> 4) switch
        {
            0x4 => 0,
            0x5 => 1,
            0x6 => 2,
            0x7 => 4,
            0x8 => 8,
            0x9 => 16,
            0xa or 0xc or 0xe => ReadRawByte(),
            0xb or 0xd or 0xf => ReadLength(),
            _ => throw new HareProtocolException($"The AMQP format code 0x{code:x2} is not valid."),
        };

    private readonly byte Peek() =>
        _position < _data.Length ? _data[_position] : throw new HareProtocolException("An AMQP value is incomplete.");

    private byte ReadRawByte()
    {
        var value = Peek();
        _position++;
        return value;
    }

    private int ReadLength()
    {
        var length = BinaryPrimitives.ReadUInt32BigEndian(Take(sizeof(uint)));
        return length <= int.MaxValue
            ? (int)length
            : throw new HareProtocolException("An AMQP value is too long.");
    }

    private ReadOnlySpan<byte> Take(int length)
    {
        if (length > Remaining)
        {
            throw new HareProtocolException("An AMQP value is longer than the data that contains it.");
        }

        var value = _data.Slice(_position, length);
        _position += length;
        return value;
    }
}
