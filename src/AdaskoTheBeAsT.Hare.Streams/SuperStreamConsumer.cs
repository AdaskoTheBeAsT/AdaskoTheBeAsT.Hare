using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Diagnostics;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Consumes all partitions of a super stream through one <see cref="StreamConsumer"/> per partition. When one of them
/// ends, all of them end, so no partition is left behind unnoticed. Newly added partitions are discovered periodically
/// and on demand.
/// </summary>
public sealed class SuperStreamConsumer : IStreamEntity
{
    private readonly StreamConsumerOptions _options;
    private readonly IStreamTopology _topology;
    private readonly StreamMessageHandler _handler;
    private readonly StreamEntityContext _context;
    private readonly Lock _stateGate = new();
    private readonly List<Task> _watchers = [];
    private readonly EntityLifetime _lifetime;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it.")]
    private readonly SuperStreamPartitionMonitor _monitor;

    private SuperStreamConsumerState _state;
    private bool _closed;

    internal SuperStreamConsumer(
        StreamConsumerOptions options,
        IEnumerable<string> partitions,
        IStreamTopology topology,
        StreamMessageHandler handler,
        StreamEntityContext context)
    {
        _options = options;
        _topology = topology;
        _handler = handler;
        _context = context;
        SuperStream = options.Stream;
        var initial = partitions.ToArray();
        var consumers = initial.ToDictionary(
            partition => partition,
            partition => new StreamConsumer(options.ToPartitionOptions(partition), options.Stream, handler, context),
            StringComparer.Ordinal);
        _state = new SuperStreamConsumerState(initial, consumers);
        _lifetime = new EntityLifetime($"consumer for the super stream '{options.Stream}'", CloseCoreAsync);
        _monitor = new SuperStreamPartitionMonitor(
            options.Stream,
            options.PartitionRefreshInterval,
            context.TimeProvider,
            context.Logger,
            ApplyRefreshAsync,
            _lifetime.CreateClosedException);
    }

    public string SuperStream { get; }

    public IReadOnlyList<string> Partitions => Volatile.Read(ref _state).ReadOnlyPartitions;

    /// <inheritdoc cref="StreamConsumer.Completion"/>
    public Task Completion => _lifetime.Completion;

    /// <inheritdoc cref="StreamConsumer.CloseReason"/>
    public HareException? CloseReason => _lifetime.CloseReason;

    /// <summary>
    /// Queries the broker for the current partitions of the super stream and starts consuming any partitions that were
    /// added since the consumer was created.
    /// </summary>
    public Task<IReadOnlyList<string>> RefreshPartitionsAsync(CancellationToken cancellationToken = default) =>
        _monitor.RefreshAsync(cancellationToken);

    /// <inheritdoc cref="StreamConsumer.StoreOffset"/>
    public void StoreOffset(
        string partition,
        ulong offset)
    {
        ArgumentNullException.ThrowIfNull(partition);
        if (!Volatile.Read(ref _state).Consumers.TryGetValue(partition, out var consumer))
        {
            throw new ArgumentException(
                $"The super stream '{SuperStream}' has no partition '{partition}'.",
                nameof(partition));
        }

        consumer.StoreOffset(offset);
    }

    /// <summary>Closes the consumers of all partitions and waits for each of them, also for those that still connect.</summary>
    public ValueTask DisposeAsync() => new(_lifetime.CloseByClientAsync());

    /// <summary>Waits until the broker accepted the consumers of all partitions.</summary>
    async Task IStreamEntity.StartAsync(CancellationToken cancellationToken)
    {
        var initial = Volatile.Read(ref _state).Consumers.Values.ToArray();
        lock (_stateGate)
        {
            foreach (var consumer in initial)
            {
                _watchers.Add(WatchAsync(consumer));
            }
        }

        await Task.WhenAll(
                initial
                    .Cast<IStreamEntity>()
                    .Select(consumer => consumer.StartAsync(cancellationToken)))
            .ConfigureAwait(false);
        _monitor.Start();
    }

    private async Task<IReadOnlyList<string>> ApplyRefreshAsync(CancellationToken cancellationToken)
    {
        var queried = await _topology.GetPartitionsAsync(SuperStream, cancellationToken).ConfigureAwait(false);
        var current = Volatile.Read(ref _state);
        if (queried.Count == 0)
        {
            return current.ReadOnlyPartitions;
        }

        var addedNames = queried
            .Where(partition => !current.Consumers.ContainsKey(partition))
            .Distinct(StringComparer.Ordinal)
            .ToArray();
        if (addedNames.Length == 0)
        {
            return current.ReadOnlyPartitions;
        }

        var created = addedNames
            .Select(partition => (
                Partition: partition,
                Consumer: new StreamConsumer(_options.ToPartitionOptions(partition), SuperStream, _handler, _context)))
            .ToArray();
        try
        {
            await Task.WhenAll(
                    created.Select(entry => ((IStreamEntity)entry.Consumer).StartAsync(cancellationToken)))
                .ConfigureAwait(false);
        }
        catch
        {
            await Task.WhenAll(created.Select(static entry => entry.Consumer.DisposeAsync().AsTask()))
                .ConfigureAwait(false);
            throw;
        }

        if (!TryCommitState(created, out var updated))
        {
            await Task.WhenAll(created.Select(static entry => entry.Consumer.DisposeAsync().AsTask()))
                .ConfigureAwait(false);
            return updated.ReadOnlyPartitions;
        }

        StreamLog.PartitionsDiscovered(_context.Logger, SuperStream, created.Length);
        return updated.ReadOnlyPartitions;
    }

    private bool TryCommitState(
        (string Partition, StreamConsumer Consumer)[] created,
        out SuperStreamConsumerState updated)
    {
        lock (_stateGate)
        {
            var latest = Volatile.Read(ref _state);
            if (_closed)
            {
                updated = latest;
                return false;
            }

            var consumers = new Dictionary<string, StreamConsumer>(latest.Consumers, StringComparer.Ordinal);
            foreach (var (partition, consumer) in created)
            {
                consumers.Add(partition, consumer);
                _watchers.Add(WatchAsync(consumer));
            }

            var nextPartitions = latest.Partitions
                .Concat(created.Select(static entry => entry.Partition))
                .ToArray();
            updated = new SuperStreamConsumerState(nextPartitions, consumers);
            Volatile.Write(ref _state, updated);
            return true;
        }
    }

    private async Task WatchAsync(StreamConsumer consumer)
    {
        await consumer.Completion.ConfigureAwait(false);
        _lifetime.Fail(consumer.CloseReason!);
    }

    private async Task CloseCoreAsync(HareException reason)
    {
        await _monitor.DisposeAsync().ConfigureAwait(false);
        StreamConsumer[] consumers;
        Task[] watchers;
        lock (_stateGate)
        {
            _closed = true;
            consumers = [.. Volatile.Read(ref _state).Consumers.Values];
            watchers = [.. _watchers];
        }

        await Task.WhenAll(consumers.Select(consumer => consumer.DisposeAsync().AsTask())).ConfigureAwait(false);
        await Task.WhenAll(watchers).ConfigureAwait(false);
    }
}
