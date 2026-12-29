using System;
using System.Buffers;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;

namespace AdaskoTheBeAsT.Hare.Amqp.Publishing;

/// <summary>A message that has no answer yet. A key of zero marks an empty place.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct QueuedMessage
{
    private readonly byte[]? _copy;

    public QueuedMessage(
        ulong key,
        OutboundMessage message)
        : this(key, message, copy: null, wasSent: false)
    {
    }

    private QueuedMessage(
        ulong key,
        OutboundMessage message,
        byte[]? copy,
        bool wasSent)
    {
        Key = key;
        Message = message;
        _copy = copy;
        WasSent = wasSent;
    }

    public ulong Key { get; }

    public OutboundMessage Message { get; }

    /// <summary>Gets a value indicating whether a lost connection may have delivered the message.</summary>
    public bool WasSent { get; }

    /// <summary>Returns the message with its own copy of the content.</summary>
    public QueuedMessage Copy()
    {
        var length = Message.Content.Length;
        if (length == 0)
        {
            return this;
        }

        var copy = ArrayPool<byte>.Shared.Rent(length);
        Message.Content.Span.CopyTo(copy);
        return new QueuedMessage(Key, Message.WithContent(copy.AsMemory(0, length)), copy, WasSent);
    }

    public QueuedMessage AsSent() => new(Key, Message, _copy, wasSent: true);

    /// <summary>Gives back the copy, if there is one. Call it once.</summary>
    public void Release()
    {
        if (_copy is not null)
        {
            ArrayPool<byte>.Shared.Return(_copy);
        }
    }
}
