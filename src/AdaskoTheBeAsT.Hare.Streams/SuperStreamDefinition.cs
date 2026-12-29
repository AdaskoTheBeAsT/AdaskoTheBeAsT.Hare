using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>A super stream to create. The settings apply to every partition.</summary>
public sealed record SuperStreamDefinition : StreamSettings
{
    public SuperStreamDefinition(
        string name,
        IEnumerable<SuperStreamPartition> partitions)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(partitions);
        Name = name;
        Partitions = [.. partitions];
        if (Partitions.Count == 0)
        {
            throw new ArgumentException("A super stream needs at least one partition.", nameof(partitions));
        }
    }

    public string Name { get; }

    public IReadOnlyList<SuperStreamPartition> Partitions { get; }

    /// <summary>
    /// Creates numbered partitions, such as <c>orders-0</c> and <c>orders-1</c>, for routing by the hash of a key.
    /// </summary>
    public static SuperStreamDefinition WithPartitions(
        string name,
        int partitionCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitionCount);
        return WithBindingKeys(
            name,
            Enumerable.Range(0, partitionCount).Select(i => i.ToString(CultureInfo.InvariantCulture)));
    }

    /// <summary>
    /// Creates one partition per binding key, such as <c>orders-emea</c>, for routing by exactly these keys.
    /// </summary>
    public static SuperStreamDefinition WithBindingKeys(
        string name,
        IEnumerable<string> bindingKeys)
    {
        ArgumentNullException.ThrowIfNull(bindingKeys);
        return new SuperStreamDefinition(
            name,
            bindingKeys.Select(key => new SuperStreamPartition($"{name}-{key}", key)));
    }
}
