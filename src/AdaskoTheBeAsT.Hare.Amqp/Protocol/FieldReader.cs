using System;
using System.Collections.Generic;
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

    public ReadOnlySpan<byte> ReadBinarySpan() => TryNext() ? _items.ReadBinary() : [];

    public byte[]? ReadBinary() => TryNext() ? _items.ReadBinary().ToArray() : null;

    public AmqpMap? ReadMap() => TryNext() ? _items.ReadMapValue() : null;

    public string[]? ReadSymbolArray()
    {
        if (!TryNext())
        {
            return null;
        }

        var value = _items.ReadValue();
        if (value.TryGetString(out var single))
        {
            return [single];
        }

        if (value.Kind != AmqpValueKind.Array)
        {
            throw new HareProtocolException("An AMQP symbol or symbol array was expected.");
        }

        var items = value.AsList();
        var symbols = new string[items.Count];
        for (var i = 0; i < items.Count; i++)
        {
            symbols[i] = items[i].TryGetString(out var text)
                ? text
                : throw new HareProtocolException("An AMQP symbol array contains a non-symbol element.");
        }

        return symbols;
    }

    public Dictionary<DeliveryTag, DeliveryState?>? ReadUnsettledMap()
    {
        if (!TryNext())
        {
            return null;
        }

        var entries = _items.ReadMap(out var pairCount);
        var map = new Dictionary<DeliveryTag, DeliveryState?>(pairCount);
        for (var i = 0; i < pairCount; i++)
        {
            if (entries.TryReadNull())
            {
                throw new HareProtocolException("The unsettled map MUST NOT contain null keys.");
            }

            var tag = DeliveryTag.FromSpan(entries.ReadBinary());
            var state = DeliveryState.Read(ref entries);
            map[tag] = state;
        }

        return map;
    }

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
