using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>A message to publish. It is encoded before the publish call returns its task.</summary>
[StructLayout(LayoutKind.Auto)]
public readonly record struct StreamOutgoingMessage
{
    private readonly ReadOnlyMemory<byte> _body;
    private readonly AmqpMessage? _message;

    /// <summary>Creates a message that has only a body.</summary>
    public StreamOutgoingMessage(ReadOnlyMemory<byte> body)
    {
        _body = body;
    }

    /// <summary>Creates a message with properties.</summary>
    public StreamOutgoingMessage(AmqpMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        _message = message;
    }

    /// <summary>
    /// Gets the value that consumers can filter by. It needs RabbitMQ 3.13 or later, and publishing fails when the broker
    /// is older.
    /// </summary>
    public string? FilterValue { get; init; }

    /// <summary>
    /// Gets the id that removes duplicates, for example a line number of an imported file. It is allowed only for a
    /// producer with a name, and every id must be larger than the one before. By default the producer counts.
    /// </summary>
    public ulong? PublishingId { get; init; }

    /// <summary>Gets a value indicating whether the message has only an opaque body without AMQP properties.</summary>
    internal bool IsPlainBody => _message is null;

    /// <summary>Gets the opaque body when <see cref="IsPlainBody"/> is <see langword="true"/>.</summary>
    internal ReadOnlyMemory<byte> PlainBody => _body;

    /// <summary>Gets the length of an opaque body. It is zero when the body is one typed value.</summary>
    internal int BodyLength => _message?.Body.Length ?? _body.Length;

    internal string? MessageIdText =>
        _message?.Properties is { } props ? Core.Diagnostics.HareTracing.FormatIdentifier(props.MessageId) : null;

    internal string? ConversationIdText =>
        _message?.Properties is { } props ? Core.Diagnostics.HareTracing.FormatIdentifier(props.CorrelationId) : null;

    internal StreamOutgoingMessage WithTraceContext(System.Diagnostics.Activity? activity)
    {
        if (activity?.Id is not { Length: > 0 })
        {
            return this;
        }

        var tracedMessage = _message is null
            ? Core.Diagnostics.HareTracing.CreateTracedMessage(activity, _body)
            : Core.Diagnostics.HareTracing.WithTraceContext(activity, _message);
        return new StreamOutgoingMessage(tracedMessage)
        {
            FilterValue = FilterValue,
            PublishingId = PublishingId,
        };
    }

    internal void Write(PooledBufferWriter writer)
    {
        if (_message is null)
        {
            AmqpMessage.WriteData(writer, _body.Span);
        }
        else
        {
            _message.Write(writer);
        }
    }

    internal void WriteLengthPrefixed(PooledBufferWriter writer)
    {
        if (_message is null)
        {
            var body = _body.Span;
            var dataLength = AmqpMessage.GetDataLength(body.Length);
            var totalLength = sizeof(uint) + dataLength;
            var target = writer.GetSpan(totalLength);
            BinaryPrimitives.WriteUInt32BigEndian(target, (uint)dataLength);
            AmqpMessage.WriteData(target[sizeof(uint)..], body);
            writer.Advance(totalLength);
            return;
        }

        var size = writer.Reserve(sizeof(uint));
        _message.Write(writer);
        writer.PatchUInt32(size, (uint)(writer.WrittenCount - size - sizeof(uint)));
    }
}
