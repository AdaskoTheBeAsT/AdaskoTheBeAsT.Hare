using System;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Implemented by an <see cref="IPartitionRouter"/> that needs to react when partitions are added to or removed from a
/// super stream, for example to invalidate cached routes.
/// </summary>
public interface IPartitionTopologyObserver
{
    void OnPartitionsChanged(ReadOnlyMemory<string> partitions);
}
