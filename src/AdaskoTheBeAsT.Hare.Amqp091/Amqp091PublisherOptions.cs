using System;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Settings of an <see cref="Amqp091Publisher"/>.</summary>
public sealed record Amqp091PublisherOptions
{
    /// <summary>Gets the number of messages that may wait for a confirm. Further publishes wait for a free place.</summary>
    public int MaxUnconfirmed { get; init; } = 1024;

    /// <summary>
    /// Gets a value indicating whether a message is sent again when the connection was lost before its confirm. Then no
    /// message is lost, but some can arrive twice. Otherwise the publish fails with a
    /// <see cref="Core.PublishOutcomeUnknownException"/>.
    /// </summary>
    public bool RepublishUnconfirmed { get; init; }

    /// <summary>Throws an <see cref="ArgumentException"/> when a value cannot work.</summary>
    public void Validate() => ToChannelOptions().Validate();

    internal Amqp091ChannelOptions ToChannelOptions() =>
        new()
        {
            MaxUnconfirmed = MaxUnconfirmed,
        };
}
