using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Diagnostics;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Publishes to a super stream through one <see cref="StreamProducer"/> per partition. A partition that cannot be reached
/// delays or fails only its own messages. Newly added partitions are discovered periodically and on demand.
/// </summary>
public sealed class SuperStreamProducer
    : ISuperStreamProducer,
        IStreamEntity
{
    private readonly SuperStreamProducerOptions _options;
    private readonly IStreamTopology _topology;
    private readonly StreamEntityContext _context;
    private readonly Lock _stateGate = new();
    private readonly EntityLifetime _lifetime;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it.")]
    private readonly SuperStreamPartitionMonitor _monitor;

    private SuperStreamProducerState _state;
    private bool _closed;

    internal SuperStreamProducer(
        SuperStreamProducerOptions options,
        IEnumerable<string> partitions,
        IStreamTopology topology,
        StreamEntityContext context)
    {
        _options = options;
        _topology = topology;
        _context = context;
        var initial = partitions.ToArray();
        var producers = initial.ToDictionary(
            partition => partition,
            partition => new StreamProducer(options.ToPartitionOptions(partition), context),
            StringComparer.Ordinal);
        _state = new SuperStreamProducerState(initial, producers);
        _lifetime = new EntityLifetime($"producer for the super stream '{options.SuperStream}'", CloseCoreAsync);
        _monitor = new SuperStreamPartitionMonitor(
            options.SuperStream,
            options.PartitionRefreshInterval,
            context.TimeProvider,
            context.Logger,
            ApplyRefreshAsync,
            _lifetime.CreateClosedException);
    }

    public string SuperStream => _options.SuperStream;

    public IReadOnlyList<string> Partitions => Volatile.Read(ref _state).ReadOnlyPartitions;

    /// <inheritdoc cref="StreamProducer.Completion"/>
    public Task Completion => _lifetime.Completion;

    /// <inheritdoc cref="StreamProducer.CloseReason"/>
    public HareException? CloseReason => _lifetime.CloseReason;

    /// <summary>
    /// Queries the broker for the current partitions of the super stream and starts producers for any partitions that
    /// were added since the producer was created.
    /// </summary>
    public Task<IReadOnlyList<string>> RefreshPartitionsAsync(CancellationToken cancellationToken = default) =>
        _monitor.RefreshAsync(cancellationToken);

    public ValueTask PublishAsync(
        string routingKey,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken = default) =>
        PublishAsync(routingKey, new StreamOutgoingMessage(body), cancellationToken);

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask PublishAsync(
        string routingKey,
        StreamOutgoingMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(routingKey);
        var state = Volatile.Read(ref _state);
        var context = new PartitionRoutingContext(SuperStream, routingKey, state.Partitions, _topology);
        var route = await _options.Router.RouteAsync(context, cancellationToken).ConfigureAwait(false);
        await PublishToAsync(state, route, routingKey, message, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Closes the producers of all partitions and waits for each of them, also for those that still connect.</summary>
    public ValueTask DisposeAsync() => new(_lifetime.CloseByClientAsync());

    /// <summary>Starts connecting to every partition without waiting for the result.</summary>
    Task IStreamEntity.StartAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        StartProducers(Volatile.Read(ref _state).Producers.Values);
        _monitor.Start();
        return Task.CompletedTask;
    }

    private static void StartProducers(IEnumerable<StreamProducer> producers)
    {
        var starts = producers
            .Cast<IStreamEntity>()
            .Select(producer => producer.StartAsync(CancellationToken.None))
            .ToArray();
        _ = ObserveAsync(starts);
    }

    /// <summary>
    /// A failure is logged by the supervisor and reported by every publish to the partition, so nothing else has to
    /// handle it.
    /// </summary>
    private static async Task ObserveAsync(Task[] starts)
    {
        foreach (var start in starts)
        {
            await start.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private static bool HasAllPartitions(
        SuperStreamProducerState state,
        ReadOnlySpan<string> route)
    {
        foreach (var partition in route)
        {
            if (!state.Producers.ContainsKey(partition))
            {
                return false;
            }
        }

        return true;
    }

    private ValueTask PublishToAsync(
        SuperStreamProducerState state,
        ReadOnlyMemory<string> route,
        string routingKey,
        StreamOutgoingMessage message,
        CancellationToken cancellationToken)
    {
        if (route.Length == 1)
        {
            return state.Producers.TryGetValue(route.Span[0], out var producer)
                ? producer.PublishAsync(message, cancellationToken)
                : RefreshAndPublishAsync(route, routingKey, message, cancellationToken);
        }

        if (route.IsEmpty)
        {
            return ValueTask.FromException(
                new PublishRejectedException(
                    $"The super stream '{SuperStream}' has no partition for the routing key '{routingKey}'."));
        }

        return HasAllPartitions(state, route.Span)
            ? PublishToManyAsync(state, route, message, cancellationToken)
            : RefreshAndPublishAsync(route, routingKey, message, cancellationToken);
    }

    private async ValueTask RefreshAndPublishAsync(
        ReadOnlyMemory<string> route,
        string routingKey,
        StreamOutgoingMessage message,
        CancellationToken cancellationToken)
    {
        await RefreshPartitionsAsync(cancellationToken).ConfigureAwait(false);
        var state = Volatile.Read(ref _state);
        if (route.Length == 1)
        {
            await GetProducer(state, route.Span[0]).PublishAsync(message, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (route.IsEmpty)
        {
            throw new PublishRejectedException(
                $"The super stream '{SuperStream}' has no partition for the routing key '{routingKey}'.");
        }

        await PublishToManyAsync(state, route, message, cancellationToken).ConfigureAwait(false);
    }

    private ValueTask PublishToManyAsync(
        SuperStreamProducerState state,
        ReadOnlyMemory<string> route,
        StreamOutgoingMessage message,
        CancellationToken cancellationToken)
    {
        var publishes = ImmutableArray.CreateBuilder<Task>(route.Length);
        foreach (var partition in route.Span)
        {
            publishes.Add(GetProducer(state, partition).PublishAsync(message, cancellationToken).AsTask());
        }

        return new ValueTask(Task.WhenAll(publishes));
    }

    private StreamProducer GetProducer(
        SuperStreamProducerState state,
        string partition) =>
        state.Producers.TryGetValue(partition, out var producer)
            ? producer
            : throw new InvalidOperationException(
                $"The router chose '{partition}', which is not a partition of the super stream '{SuperStream}'.");

    private async Task<IReadOnlyList<string>> ApplyRefreshAsync(CancellationToken cancellationToken)
    {
        var queried = await _topology.GetPartitionsAsync(SuperStream, cancellationToken).ConfigureAwait(false);
        var current = Volatile.Read(ref _state);
        if (queried.Count == 0)
        {
            return current.ReadOnlyPartitions;
        }

        var nextPartitions = queried.ToArray();
        var addedNames = nextPartitions
            .Where(partition => !current.Producers.ContainsKey(partition))
            .Distinct(StringComparer.Ordinal)
            .ToArray();
        if (addedNames.Length == 0
            && nextPartitions.SequenceEqual(current.Partitions, StringComparer.Ordinal))
        {
            return current.ReadOnlyPartitions;
        }

        var added = addedNames
            .Select(partition => (Partition: partition,
                Producer: new StreamProducer(_options.ToPartitionOptions(partition), _context)))
            .ToArray();
        if (!TryCommitState(nextPartitions, added, out var updated))
        {
            await Task.WhenAll(added.Select(static entry => entry.Producer.DisposeAsync().AsTask()))
                .ConfigureAwait(false);
            return updated.ReadOnlyPartitions;
        }

        if (added.Length > 0)
        {
            StartProducers(added.Select(static entry => entry.Producer));
            StreamLog.PartitionsDiscovered(_context.Logger, SuperStream, added.Length);
        }

        if (_options.Router is IPartitionTopologyObserver observer)
        {
            observer.OnPartitionsChanged(updated.Partitions);
        }

        return updated.ReadOnlyPartitions;
    }

    private bool TryCommitState(
        string[] nextPartitions,
        (string Partition, StreamProducer Producer)[] added,
        out SuperStreamProducerState updated)
    {
        lock (_stateGate)
        {
            var latest = Volatile.Read(ref _state);
            if (_closed)
            {
                updated = latest;
                return false;
            }

            var producers = new Dictionary<string, StreamProducer>(latest.Producers, StringComparer.Ordinal);
            foreach (var (partition, producer) in added)
            {
                producers.TryAdd(partition, producer);
            }

            updated = new SuperStreamProducerState(nextPartitions, producers);
            Volatile.Write(ref _state, updated);
            return true;
        }
    }

    private async Task CloseCoreAsync(HareException reason)
    {
        await _monitor.DisposeAsync().ConfigureAwait(false);
        StreamProducer[] producers;
        lock (_stateGate)
        {
            _closed = true;
            producers = [.. Volatile.Read(ref _state).Producers.Values];
        }

        await Task.WhenAll(producers.Select(producer => producer.DisposeAsync().AsTask())).ConfigureAwait(false);
    }
}
