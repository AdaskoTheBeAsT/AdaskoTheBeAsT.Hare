using System;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Settings of an <see cref="Amqp091Channel"/>.</summary>
public sealed record Amqp091ChannelOptions
{
    private const int LargestWindow = 1 << 20;

    /// <summary>
    /// Gets a value indicating whether the broker confirms every message. It must be <see langword="false"/> for
    /// transactions.
    /// </summary>
    public bool PublisherConfirms { get; init; } = true;

    /// <summary>Gets the number of messages that may wait for a confirm. Further publishes wait for a free place.</summary>
    public int MaxUnconfirmed { get; init; } = 1024;

    /// <summary>Throws an <see cref="ArgumentException"/> when a value cannot work.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxUnconfirmed);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxUnconfirmed, LargestWindow);
    }
}
