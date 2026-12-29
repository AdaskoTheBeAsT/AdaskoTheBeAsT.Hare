using System;
using System.Globalization;
using System.Text;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Reads client frames without the code under test.</summary>
internal sealed class WireReader
{
    private readonly byte[] _data;
    private int _position;

    public WireReader(byte[] data)
    {
        _data = data;
    }

    public byte U8() => _data[_position++];

    public byte Peek() => _data[_position];

    public ushort U16() => (ushort)((U8() << 8) | U8());

    public uint U32() => ((uint)U16() << 16) | U16();

    public ulong U64() => ((ulong)U32() << 32) | U32();

    public byte[] Bytes(int count)
    {
        var bytes = _data.AsSpan(_position, count).ToArray();
        _position += count;
        return bytes;
    }

    public string Str() => StrOrNull() ?? throw new InvalidOperationException("The client sent null.");

    public string? StrOrNull()
    {
        var length = U16();
        return length == ushort.MaxValue ? null : Encoding.UTF8.GetString(Bytes(length));
    }

    /// <summary>Reads a place in a stream as its type, followed by a colon and the value if it has one.</summary>
    public string OffsetSpec()
    {
        var type = U16();
        return type is 4 or 5
            ? string.Create(CultureInfo.InvariantCulture, $"{type}:{U64()}")
            : type.ToString(CultureInfo.InvariantCulture);
    }

    public string[] Strings()
    {
        var values = new string[U32()];
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = Str();
        }

        return values;
    }
}
