using System;
using System.Buffers.Binary;
using System.Text;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>
/// Reads the elementary types from a slice. Reading past its end is a protocol error, so a wrong length inside a
/// frame cannot reach other data.
/// </summary>
internal ref struct WireReader
{
    private ReadOnlySpan<byte> _rest;

    public WireReader(ReadOnlySpan<byte> data)
    {
        _rest = data;
    }

    public readonly bool IsEmpty => _rest.IsEmpty;

    public byte ReadByte() => Take(1)[0];

    public bool ReadBit() => (ReadByte() & 1) != 0;

    public ushort ReadUInt16() => BinaryPrimitives.ReadUInt16BigEndian(Take(sizeof(ushort)));

    public uint ReadUInt32() => BinaryPrimitives.ReadUInt32BigEndian(Take(sizeof(uint)));

    public ulong ReadUInt64() => BinaryPrimitives.ReadUInt64BigEndian(Take(sizeof(ulong)));

    public ReadOnlySpan<byte> ReadShortBytes() => Take(ReadByte());

    public ReadOnlySpan<byte> ReadLongBytes() => Take(ReadUInt32());

    public string ReadShortString() => Encoding.UTF8.GetString(ReadShortBytes());

    public string ReadLongString() => Encoding.UTF8.GetString(ReadLongBytes());

    private ReadOnlySpan<byte> Take(uint length)
    {
        if (length > (uint)_rest.Length)
        {
            throw new HareProtocolException("The broker sent a value that is longer than the data around it.");
        }

        var taken = _rest[..(int)length];
        _rest = _rest[(int)length..];
        return taken;
    }
}
