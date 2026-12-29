using System;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// A received message. The consumer uses the same object for all messages, so it is valid only until the handler returns.
/// </summary>
public sealed class StreamDelivery
{
    private readonly Action<ulong> _storeOffset;
    private ReadOnlyMemory<byte> _encoded;
    private AmqpMessageView _message;
    private bool _isParsed;

    internal StreamDelivery(
        string stream,
        Action<ulong> storeOffset)
    {
        Stream = stream;
        _storeOffset = storeOffset;
    }

    /// <summary>Gets the stream. For a super stream this is the partition.</summary>
    public string Stream { get; }

    public ulong Offset { get; private set; }

    /// <summary>Gets when the broker stored the chunk that contains the message.</summary>
    public DateTimeOffset Timestamp { get; private set; }

    /// <summary>Gets the message with its properties. It is parsed at the first use.</summary>
    public AmqpMessageView Message
    {
        get
        {
            if (!_isParsed)
            {
                _message = AmqpMessageView.Parse(_encoded);
                _isParsed = true;
            }

            return _message;
        }
    }

    /// <summary>Gets the bytes of the body without a copy.</summary>
    public ReadOnlyMemory<byte> Body
    {
        get
        {
            if (!_isParsed)
            {
                _message = AmqpMessageView.Parse(_encoded);
                _isParsed = true;
            }

            return _message.Body;
        }
    }

    /// <summary>
    /// Stores the offset of this message for the name of the consumer. It does not wait for the broker. The consumer must
    /// have <see cref="StreamConsumerOptions.Tracking"/>.
    /// </summary>
    public void StoreOffset() => _storeOffset(Offset);

    internal void Set(
        ulong offset,
        DateTimeOffset timestamp,
        ReadOnlyMemory<byte> encoded)
    {
        Offset = offset;
        Timestamp = timestamp;
        _encoded = encoded;
        _isParsed = false;
    }
}
