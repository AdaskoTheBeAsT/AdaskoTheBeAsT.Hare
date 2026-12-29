using System;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Settings of a <see cref="StreamConsumer"/> or a <see cref="SuperStreamConsumer"/>.</summary>
public sealed record StreamConsumerOptions
{
    public StreamConsumerOptions(string stream)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        Stream = stream;
    }

    /// <summary>Gets the stream, or the super stream when all its partitions are consumed.</summary>
    public string Stream { get; }

    /// <summary>
    /// Gets where to start. A stored offset has precedence when <see cref="Tracking"/> is on. After a reconnect the
    /// consumer always goes on after the last handled message.
    /// </summary>
    public StreamOffset Offset { get; init; } = StreamOffset.Next;

    /// <summary>
    /// Gets the name for the stored offsets and for the group of single active consumers. Without
    /// <see cref="SingleActiveConsumer"/> only one consumer at a time may use a name.
    /// </summary>
    public string? Name { get; init; }

    public StreamOffsetTracking Tracking { get; init; }

    /// <summary>Gets after how many handled messages automatic tracking stores the offset.</summary>
    public int AutoStoreMessageCount { get; init; } = 10_000;

    /// <summary>Gets the longest time after which automatic tracking stores a new offset.</summary>
    public TimeSpan AutoStoreInterval { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets a value indicating whether only one consumer with the same name gets messages, while the others are ready to
    /// take over. Use it with <see cref="Tracking"/>: without a stored offset, a consumer that takes over starts at the
    /// place it would have started when it was created.
    /// </summary>
    public bool SingleActiveConsumer { get; init; }

    /// <summary>
    /// Gets the number of chunks that the broker may send ahead. A chunk holds from one to some thousand messages, and
    /// the chunks that wait for the handler are kept in memory.
    /// </summary>
    public int InitialCredit { get; init; } = 10;

    public StreamFilter? Filter { get; init; }

    public StreamHandlerErrorAction OnHandlerError { get; init; }

    /// <summary>
    /// Gets how often a <see cref="SuperStreamConsumer"/> queries the broker for newly added partitions. Zero disables
    /// periodic checks; partitions can still be refreshed on demand with
    /// <see cref="SuperStreamConsumer.RefreshPartitionsAsync"/>. Ignored for a single-stream consumer.
    /// </summary>
    public TimeSpan PartitionRefreshInterval { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Throws an <see cref="ArgumentException"/> when a setting cannot work.</summary>
    public void Validate()
    {
        StreamNames.ValidateReference(Name, nameof(Name));
        ArgumentOutOfRangeException.ThrowIfLessThan(PartitionRefreshInterval, TimeSpan.Zero);
        if (Name is null
            && Tracking != StreamOffsetTracking.None)
        {
            throw new ArgumentException("Offset tracking needs the option Name.");
        }

        if (Name is null && SingleActiveConsumer)
        {
            throw new ArgumentException("A single active consumer needs the option Name.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(AutoStoreMessageCount);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(AutoStoreInterval, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(InitialCredit);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(InitialCredit, short.MaxValue);
        Filter?.Validate();
    }

    internal StreamConsumerOptions ToPartitionOptions(string partition) =>
        new(partition)
        {
            Offset = Offset,
            Name = Name,
            Tracking = Tracking,
            AutoStoreMessageCount = AutoStoreMessageCount,
            AutoStoreInterval = AutoStoreInterval,
            SingleActiveConsumer = SingleActiveConsumer,
            InitialCredit = InitialCredit,
            Filter = Filter,
            OnHandlerError = OnHandlerError,
        };
}
