using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Asks the broker for the partitions whose binding key equals the routing key. It remembers the answers, so use one
/// instance per producer, and create a new producer after the bindings changed.
/// </summary>
public sealed class BindingKeyPartitionRouter
    : IPartitionRouter,
        IPartitionTopologyObserver
{
    private const int MaxRememberedKeys = 10_000;

    private readonly ConcurrentDictionary<string, ReadOnlyMemory<string>> _routes = new(StringComparer.Ordinal);

    public ValueTask<ReadOnlyMemory<string>> RouteAsync(
        PartitionRoutingContext context,
        CancellationToken cancellationToken) =>
        _routes.TryGetValue(context.RoutingKey, out var route)
            ? ValueTask.FromResult(route)
            : AskBrokerAsync(context, cancellationToken);

    /// <summary>Forgets all cached routing answers so the next publish queries the broker again.</summary>
    public void ClearCache() => _routes.Clear();

    void IPartitionTopologyObserver.OnPartitionsChanged(ReadOnlyMemory<string> partitions) => ClearCache();

    private async ValueTask<ReadOnlyMemory<string>> AskBrokerAsync(
        PartitionRoutingContext context,
        CancellationToken cancellationToken)
    {
        ReadOnlyMemory<string> route = (await context.Topology
            .GetRouteAsync(context.SuperStream, context.RoutingKey, cancellationToken)
            .ConfigureAwait(false)).ToArray();

        // A key without a partition is not remembered, because the partition may be added later.
        if (!route.IsEmpty
            && _routes.Count < MaxRememberedKeys)
        {
            _routes.TryAdd(context.RoutingKey, route);
        }

        return route;
    }
}
