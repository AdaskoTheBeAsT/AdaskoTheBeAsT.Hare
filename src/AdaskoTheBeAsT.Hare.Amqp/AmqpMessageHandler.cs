using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Processes one message.</summary>
/// <param name="delivery">The message. Its content is valid only until the handler returns.</param>
/// <param name="cancellationToken">Canceled when the consumer is closed and the handler takes too long.</param>
/// <returns>A task that finishes when the message is processed.</returns>
public delegate ValueTask AmqpMessageHandler(
    AmqpDelivery delivery,
    CancellationToken cancellationToken);
