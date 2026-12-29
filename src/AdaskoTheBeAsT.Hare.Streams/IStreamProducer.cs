using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Publishes to one stream.</summary>
/// <remarks>
/// A finished task means that the broker stored the message. <see cref="Core.PublishRejectedException"/> means that it
/// did not, and <see cref="Core.PublishOutcomeUnknownException"/> that nobody knows. A cancellation stops the wait but
/// not the message. The order is guaranteed for messages of one batch, and for calls that start after the task of the
/// previous call finished.
/// </remarks>
public interface IStreamProducer
{
    string Stream { get; }

    ValueTask PublishAsync(
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken = default);

    ValueTask PublishAsync(
        StreamOutgoingMessage message,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Publishes many messages with one wait. If one of them fails, the task fails, although others may be stored.
    /// </summary>
    ValueTask PublishBatchAsync(
        ReadOnlyMemory<ReadOnlyMemory<byte>> bodies,
        CancellationToken cancellationToken = default);

    /// <inheritdoc cref="PublishBatchAsync(ReadOnlyMemory{ReadOnlyMemory{byte}}, CancellationToken)"/>
    ValueTask PublishBatchAsync(
        ReadOnlyMemory<StreamOutgoingMessage> messages,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Publishes up to 65535 messages as one unit with one publishing id, compressed or not. The broker handles and
    /// stores the unit as it is, so this is by far the fastest way for small messages. A unit counts as one unconfirmed
    /// message and has to fit into <see cref="StreamClientOptions.MaxFrameSize"/>. Its messages cannot have a filter value
    /// or a publishing id of their own, and AMQP clients can read them only without compression.
    /// </summary>
    ValueTask PublishCompressedBatchAsync(
        ReadOnlyMemory<ReadOnlyMemory<byte>> bodies,
        StreamCompression compression,
        CancellationToken cancellationToken = default);

    /// <inheritdoc cref="PublishCompressedBatchAsync(ReadOnlyMemory{ReadOnlyMemory{byte}}, StreamCompression, CancellationToken)"/>
    ValueTask PublishCompressedBatchAsync(
        ReadOnlyMemory<StreamOutgoingMessage> messages,
        StreamCompression compression,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the last publishing id that the broker stored for the name of this producer, or zero when there is none.
    /// </summary>
    Task<ulong> GetLastPublishingIdAsync(CancellationToken cancellationToken = default);
}
