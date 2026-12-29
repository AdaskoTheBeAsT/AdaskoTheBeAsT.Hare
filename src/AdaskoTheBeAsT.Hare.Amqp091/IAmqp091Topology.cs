using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Declares and removes queues, exchanges and bindings.</summary>
/// <remarks>
/// A request that the broker refuses closes the channel. It ends with an <see cref="Amqp091BrokerException"/>, and the
/// next operation needs a new channel.
/// </remarks>
public interface IAmqp091Topology
{
    /// <summary>Creates a queue, or checks that an existing one has the same settings.</summary>
    /// <param name="queue">The name, or an empty string to let the broker choose one.</param>
    /// <param name="durable">Whether the queue survives a restart of the broker.</param>
    /// <param name="exclusive">Whether only this connection may use the queue. It is deleted with the connection.</param>
    /// <param name="autoDelete">Whether the queue is deleted after its last consumer left.</param>
    /// <param name="arguments">Additional settings, for example <c>x-queue-type</c>.</param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    Task<Amqp091QueueInfo> QueueDeclareAsync(
        string queue,
        bool durable = true,
        bool exclusive = false,
        bool autoDelete = false,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    /// <summary>Checks that a queue exists and returns its counters.</summary>
    Task<Amqp091QueueInfo> QueueDeclarePassiveAsync(
        string queue,
        CancellationToken cancellationToken = default);

    Task QueueBindAsync(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    Task QueueUnbindAsync(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    /// <summary>Removes the messages that are ready for delivery and returns their number.</summary>
    Task<long> QueuePurgeAsync(
        string queue,
        CancellationToken cancellationToken = default);

    /// <summary>Deletes a queue and returns the number of messages that were deleted with it.</summary>
    /// <param name="queue">The name. A queue that does not exist is not an error.</param>
    /// <param name="ifUnused">Whether to refuse when the queue has consumers.</param>
    /// <param name="ifEmpty">Whether to refuse when the queue has messages.</param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    Task<long> QueueDeleteAsync(
        string queue,
        bool ifUnused = false,
        bool ifEmpty = false,
        CancellationToken cancellationToken = default);

    /// <summary>Creates an exchange, or checks that an existing one has the same settings.</summary>
    /// <param name="exchange">The name.</param>
    /// <param name="type">The type, for example <see cref="Amqp091ExchangeType.Topic"/>.</param>
    /// <param name="durable">Whether the exchange survives a restart of the broker.</param>
    /// <param name="autoDelete">Whether the exchange is deleted after its last binding was removed.</param>
    /// <param name="isInternal">Whether only other exchanges, and not clients, may publish to it.</param>
    /// <param name="arguments">Additional settings, for example <c>alternate-exchange</c>.</param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    Task ExchangeDeclareAsync(
        string exchange,
        string type,
        bool durable = true,
        bool autoDelete = false,
        bool isInternal = false,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    /// <summary>Checks that an exchange exists.</summary>
    Task ExchangeDeclarePassiveAsync(
        string exchange,
        CancellationToken cancellationToken = default);

    Task ExchangeBindAsync(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    Task ExchangeUnbindAsync(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    /// <summary>Deletes an exchange. One that does not exist is not an error.</summary>
    /// <param name="exchange">The name.</param>
    /// <param name="ifUnused">Whether to refuse when the exchange has bindings.</param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    Task ExchangeDeleteAsync(
        string exchange,
        bool ifUnused = false,
        CancellationToken cancellationToken = default);
}
