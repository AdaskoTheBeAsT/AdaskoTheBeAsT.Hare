using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>The delivery settings of an AMQP 1.0 message.</summary>
public sealed class AmqpHeader
{
    public const byte DefaultPriority = 4;

    /// <summary>
    /// Gets or sets a value indicating whether the message survives a broker restart. The AMQP default is
    /// <see langword="false"/>; RabbitMQ treats a message without a header as durable.
    /// </summary>
    public bool Durable { get; set; }

    public byte Priority { get; set; } = DefaultPriority;

    public TimeSpan? TimeToLive { get; set; }

    /// <summary>Gets or sets a value indicating whether nobody received the message before.</summary>
    public bool FirstAcquirer { get; set; }

    /// <summary>Gets or sets how often delivering the message failed before.</summary>
    public uint DeliveryCount { get; set; }

    internal static AmqpHeader Read(ref AmqpReader reader)
    {
        var items = reader.ReadList(out var count);
        var header = new AmqpHeader();
        if (count > 0
            && !items.TryReadNull())
        {
            header.Durable = items.ReadBoolean();
        }

        if (count > 1
            && !items.TryReadNull())
        {
            header.Priority = items.ReadUInt8();
        }

        if (count > 2
            && !items.TryReadNull())
        {
            header.TimeToLive = TimeSpan.FromMilliseconds(items.ReadUInt32());
        }

        if (count > 3
            && !items.TryReadNull())
        {
            header.FirstAcquirer = items.ReadBoolean();
        }

        if (count > 4
            && !items.TryReadNull())
        {
            header.DeliveryCount = items.ReadUInt32();
        }

        return header;
    }

    internal void Write(PooledBufferWriter writer)
    {
        AmqpWriter.WriteDescriptor(writer, AmqpDescriptors.Header);
        var start = AmqpWriter.BeginList(writer);
        AmqpWriter.WriteBoolean(writer, Durable);
        AmqpWriter.WriteUInt8(writer, Priority);
        if (TimeToLive is { } timeToLive)
        {
            AmqpWriter.WriteUInt32(writer, ToMilliseconds(timeToLive));
        }
        else
        {
            AmqpWriter.WriteNull(writer);
        }

        AmqpWriter.WriteBoolean(writer, FirstAcquirer);
        AmqpWriter.WriteUInt32(writer, DeliveryCount);
        AmqpWriter.EndCompound(writer, start, itemCount: 5);
    }

    private static uint ToMilliseconds(TimeSpan value) =>
        value.TotalMilliseconds is >= 0 and <= uint.MaxValue
            ? (uint)value.TotalMilliseconds
            : throw new InvalidOperationException("TimeToLive must be between 0 and 49 days.");
}
