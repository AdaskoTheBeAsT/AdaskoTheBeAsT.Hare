using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Learns whether a consumer is the active one of a queue with a single active consumer.</summary>
/// <param name="isActive">Whether the consumer gets messages.</param>
/// <param name="cancellationToken">Canceled when the consumer is closed.</param>
/// <returns>A task that finishes when the change is processed.</returns>
public delegate ValueTask AmqpActiveStateHandler(
    bool isActive,
    CancellationToken cancellationToken);
