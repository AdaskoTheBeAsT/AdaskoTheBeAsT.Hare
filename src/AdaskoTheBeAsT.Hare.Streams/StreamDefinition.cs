using System;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>A stream to create.</summary>
public sealed record StreamDefinition : StreamSettings
{
    public StreamDefinition(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
    }

    public string Name { get; }
}
