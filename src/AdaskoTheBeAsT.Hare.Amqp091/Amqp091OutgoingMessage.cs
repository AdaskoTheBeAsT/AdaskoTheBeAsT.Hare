using System;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>One message to publish. The body and the properties must not change until the publish has finished.</summary>
/// <param name="Exchange">The exchange, or an empty string for the default exchange.</param>
/// <param name="RoutingKey">The routing key. For the default exchange it is the name of the queue.</param>
/// <param name="Body">The content.</param>
/// <param name="Properties">The properties, if there are any.</param>
/// <param name="Mandatory">Whether the broker returns the message when no queue gets it.</param>
public readonly record struct Amqp091OutgoingMessage(
    string Exchange,
    string RoutingKey,
    ReadOnlyMemory<byte> Body,
    Amqp091Properties? Properties = null,
    bool Mandatory = false);
