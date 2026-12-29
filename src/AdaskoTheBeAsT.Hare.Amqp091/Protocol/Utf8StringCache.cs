using System;
using System.Text;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>
/// Turns the UTF-8 names that repeat in every delivery into strings without a new string each time. It has a fixed
/// number of places, and a new name replaces the one that shares its place. Only the read loop uses it.
/// </summary>
internal sealed class Utf8StringCache
{
    private const int Size = 256;

    private readonly byte[]?[] _keys = new byte[]?[Size];
    private readonly string?[] _values = new string?[Size];

    public string Get(ReadOnlySpan<byte> utf8)
    {
        if (utf8.IsEmpty)
        {
            return string.Empty;
        }

        var hash = 2166136261u;
        foreach (var octet in utf8)
        {
            hash = unchecked((hash ^ octet) * 16777619u);
        }

        var place = (int)((hash ^ (hash >> 16)) % Size);
        if (_keys[place] is { } key
            && utf8.SequenceEqual(key))
        {
            return _values[place]!;
        }

        var value = Encoding.UTF8.GetString(utf8);
        _keys[place] = utf8.ToArray();
        _values[place] = value;
        return value;
    }
}
