using System;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>A message that was fetched with <see cref="Amqp091Channel.GetAsync"/>. It owns its data.</summary>
public sealed class Amqp091GetResult
{
    public required string Exchange { get; init; }

    public required string RoutingKey { get; init; }

    /// <summary>Gets the number for settling the message on the channel that fetched it.</summary>
    public required ulong DeliveryTag { get; init; }

    /// <summary>Gets a value indicating whether the broker delivered the message before.</summary>
    public required bool Redelivered { get; init; }

    /// <summary>Gets the number of messages that were left in the queue.</summary>
    public required long MessageCount { get; init; }

    public required Amqp091Properties Properties { get; init; }

    public required ReadOnlyMemory<byte> Body { get; init; }
}
