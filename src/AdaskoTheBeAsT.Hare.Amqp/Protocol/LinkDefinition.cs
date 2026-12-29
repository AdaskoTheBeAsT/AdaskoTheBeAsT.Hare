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

    public AmqpMap? Filter { get; init; }

    public string? TargetAddress { get; init; }

    public AmqpMap? Properties { get; init; }
}
