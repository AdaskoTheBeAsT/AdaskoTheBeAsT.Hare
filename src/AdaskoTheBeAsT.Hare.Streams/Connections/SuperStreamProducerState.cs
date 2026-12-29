using System.Collections.Generic;
using System.Collections.ObjectModel;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Immutable partition snapshot read without locks on the super stream publish path.</summary>
internal sealed class SuperStreamProducerState
{
    public SuperStreamProducerState(
        string[] partitions,
        Dictionary<string, StreamProducer> producers)
    {
        Partitions = partitions;
        ReadOnlyPartitions = new ReadOnlyCollection<string>(partitions);
        Producers = producers;
    }

    public string[] Partitions { get; }

    public IReadOnlyList<string> ReadOnlyPartitions { get; }

    public Dictionary<string, StreamProducer> Producers { get; }
}
