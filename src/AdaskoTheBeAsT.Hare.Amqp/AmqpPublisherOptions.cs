using System;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Settings of an <see cref="AmqpPublisher"/>.</summary>
public sealed record AmqpPublisherOptions
{
    /// <summary>
    /// Gets the destination of all messages. Without it, every message must name its own in
    /// <see cref="Core.Messages.AmqpProperties.To"/>, and the broker checks each one, which is slower.
    /// </summary>
    public AmqpAddress? Address { get; init; }

    /// <summary>Gets how many messages may wait for the answer of the broker. Further calls wait.</summary>
    public int MaxUnconfirmed { get; init; } = 1024;

    /// <summary>
    /// Gets a value indicating whether messages are sent again when the connection was lost before the broker
    /// answered. A message can then arrive twice.
    /// </summary>
    public bool RepublishUnconfirmed { get; init; }

    /// <summary>Throws when a setting is not usable.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxUnconfirmed);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxUnconfirmed, 1 << 20);
    }
}
