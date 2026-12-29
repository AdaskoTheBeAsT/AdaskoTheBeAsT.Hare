using System;
using System.Buffers;
using System.Collections.Generic;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>
/// Copies of the encoded messages without an answer, for sending them again. The caller serializes access.
/// </summary>
internal sealed class UnconfirmedMessages
{
    private readonly Dictionary<ulong, UnconfirmedMessage> _messages = [];

    /// <summary>Keeps a copy until <see cref="Remove"/>.</summary>
    public void Add(
        ulong publishingId,
        ReadOnlySpan<byte> encoded,
        ushort version)
    {
        var array = ArrayPool<byte>.Shared.Rent(encoded.Length);
        encoded.CopyTo(array);
        _messages.Add(publishingId, new UnconfirmedMessage(array, encoded.Length, version));
    }

    public bool TryGet(
        ulong publishingId,
        out EncodedContent content)
    {
        var isKnown = _messages.TryGetValue(publishingId, out var message);
        content = isKnown ? message.Content : default;
        return isKnown;
    }

    public void Remove(ulong publishingId)
    {
        if (_messages.Remove(publishingId, out var message))
        {
            ArrayPool<byte>.Shared.Return(message.Array);
        }
    }

    public void Clear()
    {
        foreach (var message in _messages.Values)
        {
            ArrayPool<byte>.Shared.Return(message.Array);
        }

        _messages.Clear();
    }
}
