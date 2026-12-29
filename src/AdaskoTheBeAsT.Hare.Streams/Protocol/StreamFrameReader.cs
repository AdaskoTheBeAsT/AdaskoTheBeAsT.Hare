using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Text;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Reads the fields of one frame and refuses to read past its end.</summary>
internal ref struct StreamFrameReader
{
    private readonly ReadOnlySpan<byte> _data;
    private int _position;

    public StreamFrameReader(ReadOnlySpan<byte> data)
    {
        _data = data;
        _position = 0;
    }

    public readonly int Position => _position;

    public readonly int Remaining => _data.Length - _position;

    public byte ReadByte() => Take(sizeof(byte))[0];

    public ushort ReadUInt16() => BinaryPrimitives.ReadUInt16BigEndian(Take(sizeof(ushort)));

    public uint ReadUInt32() => BinaryPrimitives.ReadUInt32BigEndian(Take(sizeof(uint)));

    public ulong ReadUInt64() => BinaryPrimitives.ReadUInt64BigEndian(Take(sizeof(ulong)));

    public long ReadInt64() => BinaryPrimitives.ReadInt64BigEndian(Take(sizeof(long)));

    public ReadOnlySpan<byte> Take(int length)
    {
        if ((uint)length > (uint)Remaining)
        {
            throw new HareProtocolException("The broker sent a frame that ends in the middle of a field.");
        }

        var taken = _data.Slice(_position, length);
        _position += length;
        return taken;
    }

    public string? ReadString()
    {
        var length = (short)ReadUInt16();
        return length switch
        {
            -1 => null,
            < 0 => throw new HareProtocolException("The broker sent a string with a negative length."),
            _ => Encoding.UTF8.GetString(Take(length)),
        };
    }

    public string ReadRequiredString() => ReadString() ?? string.Empty;

    /// <summary>Reads the length of an array and checks that so many items can be in the rest of the frame.</summary>
    public int ReadArrayLength(int minimumItemSize)
    {
        var length = (int)ReadUInt32();
        if (length == -1)
        {
            return 0;
        }

        if (length < 0
            || length > Remaining / minimumItemSize)
        {
            throw new HareProtocolException("The broker sent an array that is longer than its frame.");
        }

        return length;
    }

    public string[] ReadStringArray()
    {
        var items = new string[ReadArrayLength(sizeof(ushort))];
        for (var i = 0; i < items.Length; i++)
        {
            items[i] = ReadRequiredString();
        }

        return items;
    }

    public Dictionary<string, string> ReadStringMap()
    {
        var count = ReadArrayLength(2 * sizeof(ushort));
        var map = new Dictionary<string, string>(count, StringComparer.Ordinal);
        for (var i = 0; i < count; i++)
        {
            var key = ReadRequiredString();
            map[key] = ReadRequiredString();
        }

        return map;
    }
}
