using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Broker;

/// <summary>What the broker knows about a link of the client.</summary>
internal sealed class BrokerLink
{
    public required ushort Channel { get; init; }

    public required uint Handle { get; init; }

    public required string Name { get; init; }

    public required bool IsClientSender { get; init; }

    public required string? Address { get; init; }

    public bool IsCoordinator { get; init; }

    public bool IsDynamicSource { get; init; }

    public required AmqpMap? Filter { get; init; }

    public required AmqpMap? Properties { get; init; }

    /// <summary>Gets or sets the number of messages that were sent on the link, with its starting value.</summary>
    public uint DeliveryCount { get; set; }

    /// <summary>Gets or sets the last credit of the client.</summary>
    public uint Credit { get; set; }
}
