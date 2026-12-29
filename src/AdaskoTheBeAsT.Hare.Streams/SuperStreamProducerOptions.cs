using System;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Settings of a <see cref="SuperStreamProducer"/>.</summary>
public sealed record SuperStreamProducerOptions
{
    public SuperStreamProducerOptions(string superStream)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(superStream);
        SuperStream = superStream;
    }

    public string SuperStream { get; }

    /// <inheritdoc cref="StreamProducerOptions.Name"/>
    public string? Name { get; init; }

    /// <summary>Gets the strategy that chooses the partition. The default is the hash of the routing key.</summary>
    public IPartitionRouter Router { get; init; } = new HashPartitionRouter();

    /// <summary>Gets the number of messages per partition that may wait for a confirm.</summary>
    public int MaxUnconfirmed { get; init; } = 4096;

    /// <inheritdoc cref="StreamProducerOptions.RepublishUnconfirmed"/>
    public bool? RepublishUnconfirmed { get; init; }

    /// <summary>
    /// Gets how often the broker is queried for newly added partitions. Zero disables periodic checks; partitions can
    /// still be refreshed on demand with <see cref="SuperStreamProducer.RefreshPartitionsAsync"/>.
    /// </summary>
    public TimeSpan PartitionRefreshInterval { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Throws an <see cref="ArgumentException"/> when a setting cannot work.</summary>
    public void Validate()
    {
        ArgumentNullException.ThrowIfNull(Router);
        ArgumentOutOfRangeException.ThrowIfLessThan(PartitionRefreshInterval, TimeSpan.Zero);
        ToPartitionOptions(SuperStream).Validate();
    }

    internal StreamProducerOptions ToPartitionOptions(string partition) =>
        new(partition)
        {
            Name = Name,
            MaxUnconfirmed = MaxUnconfirmed,
            RepublishUnconfirmed = RepublishUnconfirmed,
        };
}
