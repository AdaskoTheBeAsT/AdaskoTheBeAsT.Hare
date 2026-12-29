using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Manages queues and streams.</summary>
public interface IAmqpQueueManagement
{
    /// <summary>
    /// Creates a queue, or checks that the existing one has the same settings. Without a name the client chooses one.
    /// </summary>
    Task<AmqpQueueInfo> DeclareQueueAsync(
        AmqpQueueDefinition definition,
        CancellationToken cancellationToken = default);

    /// <summary>Returns the state of a queue, or <see langword="null"/> when it does not exist.</summary>
    Task<AmqpQueueInfo?> GetQueueAsync(
        string queue,
        CancellationToken cancellationToken = default);

    /// <summary>Deletes a queue and returns the number of messages that were in it.</summary>
    Task<long> DeleteQueueAsync(
        string queue,
        CancellationToken cancellationToken = default);

    /// <summary>Removes the messages that wait in a queue and returns their number.</summary>
    Task<long> PurgeQueueAsync(
        string queue,
        CancellationToken cancellationToken = default);
}
