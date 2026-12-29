using System;
using System.Collections.Generic;
using System.Globalization;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>The settings of a new stream. An unset property leaves the choice to the broker.</summary>
public abstract record StreamSettings
{
    /// <summary>Gets the size from which the oldest segments are deleted.</summary>
    public long? MaxLengthBytes { get; init; }

    /// <summary>Gets the age from which segments are deleted. The precision is one second.</summary>
    public TimeSpan? MaxAge { get; init; }

    /// <summary>Gets the size of one segment file.</summary>
    public long? MaxSegmentSizeBytes { get; init; }

    /// <summary>Gets the number of nodes that hold a copy.</summary>
    public int? InitialClusterSize { get; init; }

    public StreamLeaderLocator? LeaderLocator { get; init; }

    /// <summary>Gets the size of the filter in every chunk, from 16 to 255 bytes.</summary>
    public int? FilterSizeBytes { get; init; }

    /// <summary>Gets more arguments, named without the <c>x-</c> prefix.</summary>
    public IReadOnlyDictionary<string, string> Arguments { get; init; } =
        new Dictionary<string, string>(StringComparer.Ordinal);

    internal IReadOnlyCollection<KeyValuePair<string, string>> ToArguments()
    {
        Validate();
        var arguments = new Dictionary<string, string>(Arguments, StringComparer.Ordinal);
        Add(arguments, "max-length-bytes", MaxLengthBytes);
        Add(arguments, "stream-max-segment-size-bytes", MaxSegmentSizeBytes);
        Add(arguments, "initial-cluster-size", InitialClusterSize);
        Add(arguments, "stream-filter-size-bytes", FilterSizeBytes);
        if (MaxAge is { } age)
        {
            arguments["max-age"] = string.Create(
                CultureInfo.InvariantCulture,
                $"{(long)Math.Ceiling(age.TotalSeconds)}s");
        }

        if (LeaderLocator is { } locator)
        {
            arguments["queue-leader-locator"] = locator == StreamLeaderLocator.Balanced ? "balanced" : "client-local";
        }

        return arguments;
    }

    private static void Add(
        Dictionary<string, string> arguments,
        string name,
        long? value)
    {
        if (value is { } number)
        {
            arguments[name] = number.ToString(CultureInfo.InvariantCulture);
        }
    }

    private void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxLengthBytes ?? 1, nameof(MaxLengthBytes));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxSegmentSizeBytes ?? 1, nameof(MaxSegmentSizeBytes));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(InitialClusterSize ?? 1, nameof(InitialClusterSize));
        ArgumentOutOfRangeException.ThrowIfLessThan(FilterSizeBytes ?? 16, 16, nameof(FilterSizeBytes));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(FilterSizeBytes ?? 16, 255, nameof(FilterSizeBytes));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(MaxAge ?? TimeSpan.MaxValue, TimeSpan.Zero, nameof(MaxAge));
        ArgumentNullException.ThrowIfNull(Arguments);
    }
}
