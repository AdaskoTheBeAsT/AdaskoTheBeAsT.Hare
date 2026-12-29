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
    private readonly byte[]? _transactionId;

    public QueuedMessage(
        ulong key,
        OutboundMessage message,
        byte[]? transactionId = null)
        : this(key, message, copy: null, wasSent: false, transactionId)
    {
    }

    private QueuedMessage(
        ulong key,
        OutboundMessage message,
        byte[]? copy,
        bool wasSent,
        byte[]? transactionId)
    {
        Key = key;
        Message = message;
        _copy = copy;
        WasSent = wasSent;
        _transactionId = transactionId;
    }

    public ulong Key { get; }

    public OutboundMessage Message { get; }

    public bool WasSent { get; }

    public bool IsTransactional => _transactionId is not null;

    public ReadOnlyMemory<byte> TransactionId => _transactionId;

    /// <summary>Returns a copy whose content belongs to it, so that the caller can reuse its own.</summary>
    public QueuedMessage Copy()
    {
        var length = Message.Content.Length;
        if (length == 0)
        {
            return this;
        }

        var copy = ArrayPool<byte>.Shared.Rent(length);
        Message.Content.Span.CopyTo(copy);
        return new QueuedMessage(Key, Message.WithContent(copy.AsMemory(0, length)), copy, WasSent, _transactionId);
    }

    public QueuedMessage AsSent() => new(Key, Message, _copy, wasSent: true, _transactionId);

    /// <summary>Gives back the copy, if there is one. Call it once.</summary>
    public void Release()
    {
        if (_copy is not null)
        {
            ArrayPool<byte>.Shared.Return(_copy);
        }
    }
}
