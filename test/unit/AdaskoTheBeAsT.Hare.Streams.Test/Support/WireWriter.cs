using System;
using System.Collections.Generic;
using System.Text;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Builds broker frames without the code under test.</summary>
internal sealed class WireWriter
{
    private readonly List<byte> _bytes = [];

    public static byte[] Frame(
        ushort key,
        WireWriter content,
        ushort version = 1)
    {
        var body = content.ToArray();
        return new WireWriter().U32((uint)(body.Length + 4)).U16(key).U16(version).Bytes(body).ToArray();
    }

    public WireWriter U8(byte value)
    {
        _bytes.Add(value);
        return this;
    }

    public WireWriter U16(ushort value) => U8((byte)(value >> 8)).U8((byte)value);

    public WireWriter U32(uint value) => U16((ushort)(value >> 16)).U16((ushort)value);

    public WireWriter U64(ulong value) => U32((uint)(value >> 32)).U32((uint)value);

    public WireWriter Bytes(ReadOnlySpan<byte> value)
    {
        _bytes.AddRange(value);
        return this;
    }

    public WireWriter Str(string? value)
    {
        if (value is null)
        {
            return U16(ushort.MaxValue);
        }

        var bytes = Encoding.UTF8.GetBytes(value);
        return U16((ushort)bytes.Length).Bytes(bytes);
    }

    public WireWriter Strings(IReadOnlyCollection<string> values)
    {
        U32((uint)values.Count);
        foreach (var value in values)
        {
            Str(value);
        }

        return this;
    }

    public byte[] ToArray() => [.. _bytes];
}
