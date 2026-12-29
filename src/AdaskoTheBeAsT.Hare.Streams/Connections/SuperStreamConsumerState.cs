using System.Collections.Generic;
using System.Collections.ObjectModel;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Immutable partition snapshot for a <see cref="SuperStreamConsumer"/>.</summary>
internal sealed class SuperStreamConsumerState
{
    public SuperStreamConsumerState(
        string[] partitions,
        Dictionary<string, StreamConsumer> consumers)
    {
        Partitions = partitions;
        ReadOnlyPartitions = new ReadOnlyCollection<string>(partitions);
        Consumers = consumers;
    }

    public string[] Partitions { get; }

    public IReadOnlyList<string> ReadOnlyPartitions { get; }

    public Dictionary<string, StreamConsumer> Consumers { get; }
}
