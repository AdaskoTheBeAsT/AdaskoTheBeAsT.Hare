using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Publishes to the partitions of a super stream. The results mean the same as those of a stream producer.</summary>
public interface ISuperStreamProducer
{
    string SuperStream { get; }

    IReadOnlyList<string> Partitions { get; }

    ValueTask PublishAsync(
        string routingKey,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken = default);

    ValueTask PublishAsync(
        string routingKey,
        StreamOutgoingMessage message,
        CancellationToken cancellationToken = default);
}
