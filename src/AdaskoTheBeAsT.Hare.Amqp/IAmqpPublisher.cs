using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>
/// Sends messages. Every call returns when the broker accepted the message or the whole batch, and throws otherwise.
/// The token stops only the wait, so a canceled message may still be sent.
/// </summary>
public interface IAmqpPublisher
{
    /// <summary>Sends a message that has only a body. Do not change the body before the call returned.</summary>
    ValueTask PublishAsync(
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken = default);

    /// <summary>Sends a message with properties. It is encoded at once, so it can be reused.</summary>
    ValueTask PublishAsync(
        AmqpMessage message,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends messages that have only a body. The first message that the broker refuses fails the call, and the others
    /// are sent anyway.
    /// </summary>
    ValueTask PublishBatchAsync(
        IReadOnlyList<ReadOnlyMemory<byte>> bodies,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends messages with properties. The first message that the broker refuses fails the call, and the others are
    /// sent anyway.
    /// </summary>
    ValueTask PublishBatchAsync(
        IReadOnlyList<AmqpMessage> messages,
        CancellationToken cancellationToken = default);
}
