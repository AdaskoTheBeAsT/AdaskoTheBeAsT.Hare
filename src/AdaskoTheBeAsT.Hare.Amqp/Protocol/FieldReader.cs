using System;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>
/// Reads the fields of a performative in order. A field that is null, or left out at the end, returns null.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal ref struct FieldReader
{
    private AmqpReader _items;
    private int _remaining;

    private FieldReader(
        AmqpReader items,
        int count)
    {
        _items = items;
        _remaining = count;
    }

    /// <summary>Opens the list that follows a descriptor and moves <paramref name="reader"/> past it.</summary>
    public static FieldReader Open(scoped ref AmqpReader reader)
    {
        var items = reader.ReadList(out var count);
        return new FieldReader(items, count);
    }

    public uint? ReadUInt32() => TryNext() ? _items.ReadUInt32() : null;

    public ushort? ReadUInt16() => TryNext() ? _items.ReadUInt16() : null;

    public ulong? ReadUInt64() => TryNext() ? _items.ReadUInt64() : null;

    public byte? ReadUInt8() => TryNext() ? _items.ReadUInt8() : null;

    public bool? ReadBoolean() => TryNext() ? _items.ReadBoolean() : null;

    public string? ReadText() => TryNext() ? _items.ReadText() : null;

    public AmqpMap? ReadMap() => TryNext() ? _items.ReadMapValue() : null;

    public AmqpValue ReadValue() => TryNext() ? _items.ReadValue() : default;

    public uint RequireUInt32(string field) => ReadUInt32() ?? throw Missing(field);

    public bool RequireBoolean(string field) => ReadBoolean() ?? throw Missing(field);

    public string RequireText(string field) => ReadText() ?? throw Missing(field);

    /// <summary>Moves past fields that are not used.</summary>
    public void Skip(int count = 1)
    {
        for (var i = 0; i < count; i++)
        {
            if (TryNext())
            {
                _items.Skip();
            }
        }
    }

    /// <summary>Opens a field that holds a described list. Returns <see langword="false"/> when it is null.</summary>
    public bool TryReadDescribed(
        out ulong descriptor,
        out FieldReader fields)
    {
        if (!TryNext())
        {
            descriptor = 0;
            fields = default;
            return false;
        }

        descriptor = _items.ReadDescriptor();
        fields = Open(ref _items);
        return true;
    }

    private static HareProtocolException Missing(string field) =>
        new($"The broker left out the mandatory field '{field}'.");

    private bool TryNext()
    {
        if (_remaining == 0)
        {
            return false;
        }

        _remaining--;
        return !_items.TryReadNull();
    }
}
