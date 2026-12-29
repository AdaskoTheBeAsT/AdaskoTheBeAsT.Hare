using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Connections;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Publishes to a super stream through one <see cref="StreamProducer"/> per partition. A partition that cannot be reached
/// delays or fails only its own messages.
/// </summary>
public sealed class SuperStreamProducer
    : ISuperStreamProducer,
        IStreamEntity
{
    private readonly SuperStreamProducerOptions _options;
    private readonly IStreamTopology _topology;
    private readonly string[] _partitions;
    private readonly Dictionary<string, StreamProducer> _producers;
    private readonly EntityLifetime _lifetime;

    internal SuperStreamProducer(
        SuperStreamProducerOptions options,
        IEnumerable<string> partitions,
        IStreamTopology topology,
        StreamEntityContext context)
    {
        _options = options;
        _topology = topology;
        _partitions = [.. partitions];
        _producers = _partitions.ToDictionary(
            partition => partition,
            partition => new StreamProducer(options.ToPartitionOptions(partition), context),
            StringComparer.Ordinal);
        _lifetime = new EntityLifetime($"producer for the super stream '{options.SuperStream}'", CloseCoreAsync);
    }

    public string SuperStream => _options.SuperStream;

    public IReadOnlyList<string> Partitions => _partitions.AsReadOnly();

    /// <inheritdoc cref="StreamProducer.Completion"/>
    public Task Completion => _lifetime.Completion;

    /// <inheritdoc cref="StreamProducer.CloseReason"/>
    public HareException? CloseReason => _lifetime.CloseReason;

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
        var context = new PartitionRoutingContext(SuperStream, routingKey, _partitions, _topology);
        var route = await _options.Router.RouteAsync(context, cancellationToken).ConfigureAwait(false);
        await PublishToAsync(route, routingKey, message, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Closes the producers of all partitions and waits for each of them, also for those that still connect.</summary>
    public ValueTask DisposeAsync() => new(_lifetime.CloseByClientAsync());

    /// <summary>Starts connecting to every partition without waiting for the result.</summary>
    Task IStreamEntity.StartAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var starts = _producers.Values
            .Cast<IStreamEntity>()
            .Select(producer => producer.StartAsync(CancellationToken.None))
            .ToArray();
        _ = ObserveAsync(starts);
        return Task.CompletedTask;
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

    private ValueTask PublishToAsync(
        ReadOnlyMemory<string> route,
        string routingKey,
        StreamOutgoingMessage message,
        CancellationToken cancellationToken)
    {
        if (route.Length == 1)
        {
            return GetProducer(route.Span[0]).PublishAsync(message, cancellationToken);
        }

        if (route.IsEmpty)
        {
            return ValueTask.FromException(
                new PublishRejectedException(
                    $"The super stream '{SuperStream}' has no partition for the routing key '{routingKey}'."));
        }

        var publishes = ImmutableArray.CreateBuilder<Task>(route.Length);
        foreach (var partition in route.Span)
        {
            publishes.Add(GetProducer(partition).PublishAsync(message, cancellationToken).AsTask());
        }

        return new ValueTask(Task.WhenAll(publishes));
    }

    private StreamProducer GetProducer(string partition) =>
        _producers.TryGetValue(partition, out var producer)
            ? producer
            : throw new InvalidOperationException(
                $"The router chose '{partition}', which is not a partition of the super stream '{SuperStream}'.");

    private Task CloseCoreAsync(HareException reason) =>
        Task.WhenAll(_producers.Values.Select(producer => producer.DisposeAsync().AsTask()));
}
