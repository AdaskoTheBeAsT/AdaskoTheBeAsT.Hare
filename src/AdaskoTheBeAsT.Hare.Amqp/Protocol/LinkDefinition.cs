using System.Collections.Generic;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>What a link connects and how its messages are settled.</summary>
internal sealed class LinkDefinition
{
    public required string Name { get; init; }

    /// <summary>Gets a value indicating whether this client receives on the link.</summary>
    public required bool IsReceiver { get; init; }

    /// <summary>Gets a value indicating whether messages are settled when they are sent.</summary>
    public bool IsPreSettled { get; init; }

    public string? SourceAddress { get; init; }

    public uint? SourceDurability { get; init; }

    public string? SourceExpiryPolicy { get; init; }

    public uint? SourceTimeout { get; init; }

    public bool SourceDynamic { get; init; }

    public AmqpMap? Filter { get; init; }

    public string[]? SourceOutcomes { get; init; }

    public string[]? SourceCapabilities { get; init; }

    public string? TargetAddress { get; init; }

    public uint? TargetDurability { get; init; }

    public string? TargetExpiryPolicy { get; init; }

    public uint? TargetTimeout { get; init; }

    public bool TargetDynamic { get; init; }

    public bool TargetIsCoordinator { get; init; }

    public string[]? TargetCapabilities { get; init; }

    public IReadOnlyDictionary<DeliveryTag, DeliveryState?>? Unsettled { get; init; }

    public bool IncompleteUnsettled { get; init; }

    public AmqpMap? Properties { get; init; }
}
