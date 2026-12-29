using System;
using System.Collections.Generic;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Numbers about a stream. An offset is <see langword="null"/> while the stream is empty.</summary>
public sealed record StreamStatistics
{
    public StreamStatistics(IReadOnlyDictionary<string, long> values)
    {
        ArgumentNullException.ThrowIfNull(values);
        Values = values;
    }

    /// <summary>Gets everything that the broker reported.</summary>
    public IReadOnlyDictionary<string, long> Values { get; }

    /// <summary>Gets the offset of the first message that is still stored.</summary>
    public ulong? FirstOffset => GetOffset("first_chunk_id");

    /// <summary>Gets the offset of the first message in the newest chunk that is stored on enough nodes.</summary>
    public ulong? CommittedChunkOffset => GetOffset("committed_chunk_id");

    private ulong? GetOffset(string name) =>
        Values.TryGetValue(name, out var value) && value >= 0 ? (ulong)value : null;
}
