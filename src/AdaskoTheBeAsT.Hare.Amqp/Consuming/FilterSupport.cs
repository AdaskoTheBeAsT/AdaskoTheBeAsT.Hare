using System;
using System.Buffers;
using System.Collections.Generic;
using System.Linq;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>Finds the filters of a consumer that the broker does not apply.</summary>
internal static class FilterSupport
{
    private static readonly Version PropertyFilterVersion = new(4, 1);
    private static readonly Version SqlFilterVersion = new(4, 2);
    private static readonly SearchValues<char> VersionCharacters = SearchValues.Create("0123456789.");

    /// <summary>Returns the names of the filters that have no effect.</summary>
    /// <param name="requested">The filters of the consumer.</param>
    /// <param name="accepted">The filters in the answer of the broker.</param>
    /// <param name="brokerVersion">The version that the broker reported, if any.</param>
    public static string[] FindIgnored(
        AmqpMap? requested,
        AmqpMap? accepted,
        string? brokerVersion)
    {
        if (requested is null)
        {
            return [];
        }

        var version = ParseVersion(brokerVersion);
        return requested
            .Select(entry => entry.Key.AsString())
            .Where(name =>
                accepted?.ContainsKey(name) != true || IsOlder(version, GetRequiredVersion(name)))
            .ToArray();
    }

    // RabbitMQ 4.0 repeats every filter in its answer, also those that it does not know. Without this check the
    // consumer would get all messages.
    private static Version? GetRequiredVersion(string filter) =>
        filter switch
        {
            "amqp:properties-filter" or "amqp:application-properties-filter" => PropertyFilterVersion,
            "sql-filter" => SqlFilterVersion,
            _ => null,
        };

    /// <summary>Reads the leading numbers of a version such as <c>4.3.0-beta.1</c>.</summary>
    private static Version? ParseVersion(string? text)
    {
        var numbers = text.AsSpan();
        var end = numbers.IndexOfAnyExcept(VersionCharacters);
        if (end >= 0)
        {
            numbers = numbers[..end];
        }

        return Version.TryParse(numbers, out var version) ? version : null;
    }

    private static bool IsOlder(
        Version? version,
        Version? required) =>
        version is not null && required is not null && version < required;
}
