using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp.IntegrationTest;

/// <summary>Tells what the tested broker can do.</summary>
internal static class BrokerVersions
{
    public static readonly Version PropertyFilters = new(4, 1);

    public static readonly Version SqlFilters = new(4, 2);

    /// <summary>The oldest tested version that reports the state of a single active consumer.</summary>
    public static readonly Version ActiveState = new(4, 1);

    public static readonly Version ConsumerTimeout = new(4, 3);

    /// <summary>The oldest tested version that explains a refused message.</summary>
    public static readonly Version RejectionDetails = new(4, 1);

    public static async Task<bool> IsAtLeastAsync(
        AmqpClient client,
        Version minimum)
    {
        var connection = await client.GetConnectionAsync();
        return Version.Parse(connection.BrokerProperties!["version"].AsString()) >= minimum;
    }
}
