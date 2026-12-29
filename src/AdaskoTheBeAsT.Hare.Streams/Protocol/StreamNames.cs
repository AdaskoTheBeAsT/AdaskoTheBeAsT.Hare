using System;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Checks the names of producers and consumers.</summary>
internal static class StreamNames
{
    private const int MaxReferenceLength = 256;

    public static void ValidateReference(
        string? name,
        string parameterName)
    {
        if (name is null)
        {
            return;
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(name, parameterName);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(name.Length, MaxReferenceLength, parameterName);
    }
}
