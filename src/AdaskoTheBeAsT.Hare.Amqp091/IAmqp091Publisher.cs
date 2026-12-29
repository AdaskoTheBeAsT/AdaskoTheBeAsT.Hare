using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Publishes messages.</summary>
public interface IAmqp091Publisher
{
    /// <summary>
    /// Publishes a message. With publisher confirms, the returned task finishes when the broker has accepted it. The
    /// token stops only the waiting, so a canceled message can still arrive.
    /// </summary>
    /// <param name="exchange">The exchange, or an empty string for the default exchange.</param>
    /// <param name="routingKey">The routing key. For the default exchange it is the name of the queue.</param>
    /// <param name="body">The content. It must not change until the returned task finishes.</param>
    /// <param name="properties">The properties, if there are any.</param>
    /// <param name="mandatory">
    /// Whether the publish fails with <see cref="Amqp091MessageReturnedException"/> when no queue gets the message.
    /// </param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    ValueTask PublishAsync(
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        Amqp091Properties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Publishes several messages in order and waits for all of them. It fails with the first failure, while the other
    /// messages of the batch can still be accepted.
    /// </summary>
    ValueTask PublishAsync(
        ReadOnlyMemory<Amqp091OutgoingMessage> messages,
        CancellationToken cancellationToken = default);
}
