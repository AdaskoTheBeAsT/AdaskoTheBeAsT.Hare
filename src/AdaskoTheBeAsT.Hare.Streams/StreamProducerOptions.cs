using System;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Settings of a <see cref="StreamProducer"/>.</summary>
public sealed record StreamProducerOptions
{
    public StreamProducerOptions(string stream)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        Stream = stream;
    }

    public string Stream { get; }

    /// <summary>
    /// Gets the name under which the broker remembers the last publishing id, so it can drop duplicates. Only one
    /// producer at a time may use a name.
    /// </summary>
    public string? Name { get; init; }

    /// <summary>Gets the number of messages that may wait for a confirm. Further publishes wait.</summary>
    public int MaxUnconfirmed { get; init; } = 4096;

    /// <summary>
    /// Gets a value indicating whether messages without an answer are sent again after a reconnect. The default is
    /// <see langword="true"/> for a producer with a name, because the broker then drops duplicates, and
    /// <see langword="false"/> otherwise. Without this, such a publish fails with
    /// <see cref="Core.PublishOutcomeUnknownException"/>.
    /// </summary>
    public bool? RepublishUnconfirmed { get; init; }

    /// <summary>Throws an <see cref="ArgumentException"/> when a setting cannot work.</summary>
    public void Validate()
    {
        StreamNames.ValidateReference(Name, nameof(Name));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxUnconfirmed);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxUnconfirmed, 1 << 24);
    }
}
