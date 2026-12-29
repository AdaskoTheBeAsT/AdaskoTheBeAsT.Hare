using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>
/// One AMQP value: a message property, a header, or a queue argument. Numbers, dates and flags are stored without
/// boxing.
/// </summary>
[StructLayout(LayoutKind.Auto)]
public readonly struct AmqpValue : IEquatable<AmqpValue>
{
    private readonly object? _object;
    private readonly long _bits;

    private AmqpValue(
        AmqpValueKind kind,
        long bits,
        object? value = null)
    {
        Kind = kind;
        _bits = bits;
        _object = value;
    }

    public static AmqpValue Null => default;

    public AmqpValueKind Kind { get; }

    public bool IsNull => Kind == AmqpValueKind.Null;

    public static implicit operator AmqpValue(bool value) => FromBoolean(value);

    public static implicit operator AmqpValue(byte value) => FromByte(value);

    public static implicit operator AmqpValue(sbyte value) => FromSByte(value);

    public static implicit operator AmqpValue(ushort value) => FromUInt16(value);

    public static implicit operator AmqpValue(short value) => FromInt16(value);

    public static implicit operator AmqpValue(uint value) => FromUInt32(value);

    public static implicit operator AmqpValue(int value) => FromInt32(value);

    public static implicit operator AmqpValue(ulong value) => FromUInt64(value);

    public static implicit operator AmqpValue(long value) => FromInt64(value);

    public static implicit operator AmqpValue(float value) => FromSingle(value);

    public static implicit operator AmqpValue(double value) => FromDouble(value);

    public static implicit operator AmqpValue(decimal value) => FromDecimal(value);

    public static implicit operator AmqpValue(char value) => FromChar(value);

    public static implicit operator AmqpValue(DateTimeOffset value) => FromTimestamp(value);

    public static implicit operator AmqpValue(Guid value) => FromGuid(value);

    public static implicit operator AmqpValue(string? value) => FromString(value);

    public static implicit operator AmqpValue(byte[]? value) => FromBytes(value);

    public static implicit operator AmqpValue(ReadOnlyMemory<byte> value) => FromBinary(value);

    public static implicit operator AmqpValue(AmqpMap? value) => FromMap(value);

    public static bool operator ==(
        AmqpValue left,
        AmqpValue right) =>
        left.Equals(right);

    public static bool operator !=(
        AmqpValue left,
        AmqpValue right) =>
        !left.Equals(right);

    public static AmqpValue FromBoolean(bool value) => new(AmqpValueKind.Boolean, value ? 1 : 0);

    public static AmqpValue FromByte(byte value) => new(AmqpValueKind.UInt8, value);

    public static AmqpValue FromSByte(sbyte value) => new(AmqpValueKind.Int8, value);

    public static AmqpValue FromUInt16(ushort value) => new(AmqpValueKind.UInt16, value);

    public static AmqpValue FromInt16(short value) => new(AmqpValueKind.Int16, value);

    public static AmqpValue FromUInt32(uint value) => new(AmqpValueKind.UInt32, value);

    public static AmqpValue FromInt32(int value) => new(AmqpValueKind.Int32, value);

    public static AmqpValue FromUInt64(ulong value) => new(AmqpValueKind.UInt64, unchecked((long)value));

    public static AmqpValue FromInt64(long value) => new(AmqpValueKind.Int64, value);

    public static AmqpValue FromSingle(float value) => new(AmqpValueKind.Single, BitConverter.SingleToInt32Bits(value));

    public static AmqpValue FromDouble(double value) =>
        new(AmqpValueKind.Double, BitConverter.DoubleToInt64Bits(value));

    /// <summary>Creates a decimal. AMQP 1.0 uses IEEE 754-2008 decimal formats; AMQP 0-9-1 supports up to 32 bits and 28 decimal places.</summary>
    public static AmqpValue FromDecimal(decimal value) => new(AmqpValueKind.Decimal, 0, value);

    public static AmqpValue FromChar(char value) => new(AmqpValueKind.Char, value);

    public static AmqpValue FromRune(Rune value) => new(AmqpValueKind.Char, value.Value);

    /// <summary>Creates a point in time with millisecond precision. AMQP 0-9-1 sends whole seconds.</summary>
    public static AmqpValue FromTimestamp(DateTimeOffset value) => FromUnixMilliseconds(value.ToUnixTimeMilliseconds());

    /// <summary>Creates a point in time from the milliseconds since 1970-01-01 UTC.</summary>
    public static AmqpValue FromUnixMilliseconds(long value) => new(AmqpValueKind.Timestamp, value);

    public static AmqpValue FromGuid(Guid value) => new(AmqpValueKind.Guid, 0, value);

    public static AmqpValue FromString(string? value) =>
        value is null ? default : new AmqpValue(AmqpValueKind.String, 0, value);

    /// <summary>Creates a symbol, which is a name from a fixed set. It may contain only ASCII characters.</summary>
    public static AmqpValue FromSymbol(string? value)
    {
        if (value is null)
        {
            return default;
        }

        if (!Ascii.IsValid(value))
        {
            throw new ArgumentException("A symbol may contain only ASCII characters.", nameof(value));
        }

        return new AmqpValue(AmqpValueKind.Symbol, 0, value);
    }

    public static AmqpValue FromBytes(byte[]? value) =>
        value is null ? default : new AmqpValue(AmqpValueKind.Binary, (long)value.Length << 32, value);

    /// <summary>Wraps binary data. The data is copied only when it is not backed by an array.</summary>
    public static AmqpValue FromBinary(ReadOnlyMemory<byte> value) =>
        MemoryMarshal.TryGetArray(value, out var segment) && segment.Array is { } array
            ? new AmqpValue(AmqpValueKind.Binary, ((long)segment.Count << 32) | (uint)segment.Offset, array)
            : FromBytes(value.ToArray());

    public static AmqpValue FromList(params AmqpValue[]? values) =>
        values is null ? default : new AmqpValue(AmqpValueKind.List, 0, values);

    /// <summary>Creates an array. All values must have the same kind.</summary>
    public static AmqpValue FromArray(params AmqpValue[]? values)
    {
        if (values is null)
        {
            return default;
        }

        for (var i = 1; i < values.Length; i++)
        {
            if (values[i].Kind != values[0].Kind)
            {
                throw new ArgumentException("All values of an array must have the same kind.", nameof(values));
            }
        }

        return new AmqpValue(AmqpValueKind.Array, 0, values);
    }

    public static AmqpValue FromMap(AmqpMap? value) =>
        value is null ? default : new AmqpValue(AmqpValueKind.Map, 0, value);

    public static AmqpValue FromDescribed(AmqpDescribed? value) =>
        value is null ? default : new AmqpValue(AmqpValueKind.Described, 0, value);

    public bool AsBoolean() => Kind == AmqpValueKind.Boolean ? _bits != 0 : throw WrongKind("a boolean");

    /// <summary>Returns the value of any integer kind that fits.</summary>
    public long AsInt64() => TryGetInt64(out var value) ? value : throw WrongKind("a 64-bit integer");

    /// <summary>Returns the value of any integer kind that is not negative.</summary>
    public ulong AsUInt64()
    {
        if (Kind == AmqpValueKind.UInt64)
        {
            return unchecked((ulong)_bits);
        }

        return TryGetInt64(out var value) && value >= 0 ? (ulong)value : throw WrongKind("an unsigned integer");
    }

    public double AsDouble() =>
        Kind switch
        {
            AmqpValueKind.Double => BitConverter.Int64BitsToDouble(_bits),
            AmqpValueKind.Single => BitConverter.Int32BitsToSingle((int)_bits),
            _ => throw WrongKind("a floating point number"),
        };

    public float AsSingle() =>
        Kind == AmqpValueKind.Single
            ? BitConverter.Int32BitsToSingle((int)_bits)
            : throw WrongKind("a single precision number");

    public decimal AsDecimal() => _object is decimal value ? value : throw WrongKind("a decimal");

    public Rune AsRune() => Kind == AmqpValueKind.Char ? new Rune((int)_bits) : throw WrongKind("a character");

    /// <summary>
    /// Returns the time. AMQP allows times that .NET cannot represent; they become the earliest or the latest one.
    /// </summary>
    public DateTimeOffset AsTimestamp()
    {
        var milliseconds = AsUnixMilliseconds();
        if (milliseconds < DateTimeOffset.MinValue.ToUnixTimeMilliseconds())
        {
            return DateTimeOffset.MinValue;
        }

        return milliseconds > DateTimeOffset.MaxValue.ToUnixTimeMilliseconds()
            ? DateTimeOffset.MaxValue
            : DateTimeOffset.FromUnixTimeMilliseconds(milliseconds);
    }

    public long AsUnixMilliseconds() => Kind == AmqpValueKind.Timestamp ? _bits : throw WrongKind("a timestamp");

    public Guid AsGuid() => _object is Guid value ? value : throw WrongKind("a GUID");

    /// <summary>Returns the text of a string or a symbol.</summary>
    public string AsString() => TryGetString(out var value) ? value : throw WrongKind("a string");

    public ReadOnlyMemory<byte> AsBinary() =>
        Kind == AmqpValueKind.Binary
            ? new ReadOnlyMemory<byte>((byte[])_object!, (int)_bits, (int)(_bits >> 32))
            : throw WrongKind("binary data");

    /// <summary>Returns the elements of a list or an array.</summary>
    public IReadOnlyList<AmqpValue> AsList() => _object is AmqpValue[] values ? values : throw WrongKind("a list");

    public AmqpMap AsMap() => _object as AmqpMap ?? throw WrongKind("a map");

    public AmqpDescribed AsDescribed() => _object as AmqpDescribed ?? throw WrongKind("a described value");

    public bool TryGetInt64(out long value)
    {
        value = _bits;
        return Kind switch
        {
            AmqpValueKind.UInt8 or AmqpValueKind.Int8 or AmqpValueKind.UInt16 or AmqpValueKind.Int16
                or AmqpValueKind.UInt32 or AmqpValueKind.Int32 or AmqpValueKind.Int64 => true,
            AmqpValueKind.UInt64 => _bits >= 0,
            _ => false,
        };
    }

    public bool TryGetString([NotNullWhen(true)] out string? value)
    {
        value = Kind is AmqpValueKind.String or AmqpValueKind.Symbol ? (string)_object! : null;
        return value is not null;
    }

    public bool Equals(AmqpValue other)
    {
        if (Kind != other.Kind)
        {
            return false;
        }

        return Kind switch
        {
            AmqpValueKind.Binary => AsBinary().Span.SequenceEqual(other.AsBinary().Span),
            AmqpValueKind.List or AmqpValueKind.Array => AsList().SequenceEqual(other.AsList()),
            _ => _bits == other._bits && Equals(_object, other._object),
        };
    }

    public override bool Equals(object? obj) => obj is AmqpValue other && Equals(other);

    public override int GetHashCode()
    {
        HashCode hash = default;
        hash.Add(Kind);
        switch (Kind)
        {
            case AmqpValueKind.Binary:
                hash.AddBytes(AsBinary().Span);
                break;
            case AmqpValueKind.List or AmqpValueKind.Array:
                foreach (var item in AsList())
                {
                    hash.Add(item);
                }

                break;
            default:
                hash.Add(_bits);
                hash.Add(_object);
                break;
        }

        return hash.ToHashCode();
    }

    public override string ToString() =>
        Kind switch
        {
            AmqpValueKind.Null => "null",
            AmqpValueKind.Boolean => _bits != 0 ? "true" : "false",
            AmqpValueKind.UInt64 => unchecked((ulong)_bits).ToString(CultureInfo.InvariantCulture),
            AmqpValueKind.Single or AmqpValueKind.Double => AsDouble().ToString(CultureInfo.InvariantCulture),
            AmqpValueKind.Char => AsRune().ToString(),
            AmqpValueKind.Timestamp => AsTimestamp().ToString("O", CultureInfo.InvariantCulture),
            AmqpValueKind.Binary => string.Create(CultureInfo.InvariantCulture, $"binary({AsBinary().Length})"),
            AmqpValueKind.List or AmqpValueKind.Array => $"[{string.Join(", ", AsList())}]",
            _ => _object is null
                ? _bits.ToString(CultureInfo.InvariantCulture)
                : Convert.ToString(_object, CultureInfo.InvariantCulture) ?? string.Empty,
        };

    private InvalidOperationException WrongKind(string expected) => new($"The AMQP value is {Kind}, not {expected}.");
}
