using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// A running consumer. Disposing it stops new deliveries, waits for the running handlers and gives the messages that
/// were not handled back to the broker. Do not dispose it from its own handler, because the two would wait for each
/// other until the close timeout.
/// </summary>
public interface IAmqp091Consumer : IAsyncDisposable
{
    string ConsumerTag { get; }

    /// <summary>
    /// Gets a task that finishes, without an error, when the consumer has ended and its last handler has returned.
    /// </summary>
    Task Completion { get; }

    /// <summary>Gets why the consumer ended, or <see langword="null"/> while it runs or when it was disposed.</summary>
    HareException? CloseReason { get; }
}
