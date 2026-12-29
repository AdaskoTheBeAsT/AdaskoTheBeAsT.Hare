using System;
using System.Collections.Generic;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Limits what the broker sends to chunks that probably contain one of the values. The broker compares whole chunks and
/// not single messages, so <see cref="Predicate"/> has to remove the rest. It needs RabbitMQ 3.13 or later.
/// </summary>
public sealed record StreamFilter
{
    public StreamFilter(params IReadOnlyList<string> values)
    {
        ArgumentNullException.ThrowIfNull(values);
        Values = [.. values];
    }

    /// <summary>Gets the values to receive. A producer sets them in <see cref="StreamOutgoingMessage.FilterValue"/>.</summary>
    public IReadOnlyList<string> Values { get; }

    /// <summary>Gets a value indicating whether messages without a filter value are received too.</summary>
    public bool MatchUnfiltered { get; init; }

    /// <summary>
    /// Gets the function that decides for each message whether the handler gets it. The filter value is not a part of the
    /// message, so the producer has to put it, for example, into an application property too.
    /// </summary>
    public Func<StreamDelivery, bool>? Predicate { get; init; }

    internal void Validate()
    {
        if (Values.Count == 0)
        {
            throw new ArgumentException("A filter needs at least one value.");
        }

        foreach (var value in Values)
        {
            ArgumentException.ThrowIfNullOrEmpty(value, nameof(Values));
        }
    }
}
