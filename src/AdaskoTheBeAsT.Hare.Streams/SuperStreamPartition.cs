using System;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>One stream of a super stream, with the routing key that leads to it.</summary>
public sealed record SuperStreamPartition
{
    public SuperStreamPartition(
        string stream,
        string bindingKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        ArgumentNullException.ThrowIfNull(bindingKey);
        Stream = stream;
        BindingKey = bindingKey;
    }

    public string Stream { get; }

    public string BindingKey { get; }
}
