using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Connections;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Consumes all partitions of a super stream through one <see cref="StreamConsumer"/> per partition. When one of them
/// ends, all of them end, so no partition is left behind unnoticed.
/// </summary>
public sealed class SuperStreamConsumer : IStreamEntity
{
    private readonly Dictionary<string, StreamConsumer> _consumers;
    private readonly string[] _partitions;
    private readonly EntityLifetime _lifetime;
    private Task[] _watchers = [];

    internal SuperStreamConsumer(
        StreamConsumerOptions options,
        IEnumerable<string> partitions,
        StreamMessageHandler handler,
        StreamEntityContext context)
    {
        SuperStream = options.Stream;
        _partitions = [.. partitions];
        _consumers = _partitions.ToDictionary(
            partition => partition,
            partition => new StreamConsumer(options.ToPartitionOptions(partition), options.Stream, handler, context),
            StringComparer.Ordinal);
        _lifetime = new EntityLifetime($"consumer for the super stream '{options.Stream}'", CloseCoreAsync);
    }

    public string SuperStream { get; }

    public IReadOnlyList<string> Partitions => _partitions.AsReadOnly();

    /// <inheritdoc cref="StreamConsumer.Completion"/>
    public Task Completion => _lifetime.Completion;

    /// <inheritdoc cref="StreamConsumer.CloseReason"/>
    public HareException? CloseReason => _lifetime.CloseReason;

    /// <inheritdoc cref="StreamConsumer.StoreOffset"/>
    public void StoreOffset(
        string partition,
        ulong offset)
    {
        ArgumentNullException.ThrowIfNull(partition);
        if (!_consumers.TryGetValue(partition, out var consumer))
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
    Task IStreamEntity.StartAsync(CancellationToken cancellationToken)
    {
        _watchers = [.. _consumers.Values.Select(WatchAsync)];
        return Task.WhenAll(
            _consumers.Values
                .Cast<IStreamEntity>()
                .Select(consumer => consumer.StartAsync(cancellationToken)));
    }

    private async Task WatchAsync(StreamConsumer consumer)
    {
        await consumer.Completion.ConfigureAwait(false);
        _lifetime.Fail(consumer.CloseReason!);
    }

    private async Task CloseCoreAsync(HareException reason)
    {
        await Task.WhenAll(_consumers.Values.Select(consumer => consumer.DisposeAsync().AsTask()))
            .ConfigureAwait(false);
        await Task.WhenAll(_watchers).ConfigureAwait(false);
    }
}
