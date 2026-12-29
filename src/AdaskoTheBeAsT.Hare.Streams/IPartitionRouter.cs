using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Chooses the partitions of a super stream for a message.</summary>
public interface IPartitionRouter
{
    /// <summary>
    /// Returns the partitions that get the message. Without any, the publish fails with
    /// <see cref="Core.PublishRejectedException"/>.
    /// </summary>
    ValueTask<ReadOnlyMemory<string>> RouteAsync(
        PartitionRoutingContext context,
        CancellationToken cancellationToken);
}
