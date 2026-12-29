using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// The entry point for RabbitMQ streams. It connects on first use, connects again after a loss, and owns every connection,
/// producer and consumer. Use one instance per application.
/// </summary>
/// <remarks>All members can be used from several threads at the same time.</remarks>
public sealed class StreamClient : IAsyncDisposable
{
    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it.")]
    private readonly StreamLocator _locator;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it.")]
    private readonly StreamConnectionPool _producerConnections;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it.")]
    private readonly StreamConnectionPool _consumerConnections;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it.")]
    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP002:Dispose member",
        Justification = "CloseCoreAsync disposes it.")]
    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP006:Implement IDisposable",
        Justification = "The class implements IAsyncDisposable.")]
    private readonly HareMetrics _metrics;

    private readonly StreamEntityContext _context;
    private readonly Lock _gate = new();
    private readonly HashSet<IStreamEntity> _entities = [];
    private Task? _disposal;

    /// <summary>Creates a client. Nothing is connected yet.</summary>
    /// <param name="options">The settings. Later changes to its lists have no effect.</param>
    /// <param name="loggerFactory">Receives the log, or <see langword="null"/> for none.</param>
    /// <param name="meterFactory">Creates the meter, or <see langword="null"/> for a meter of its own.</param>
    /// <param name="timeProvider">Measures time, or <see langword="null"/> for the system clock.</param>
    public StreamClient(
        StreamClientOptions options,
        ILoggerFactory? loggerFactory = null,
        IMeterFactory? meterFactory = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        var copy = options.Copy();
        var time = timeProvider ?? TimeProvider.System;
        var logger = (ILogger?)loggerFactory?.CreateLogger<StreamClient>() ?? NullLogger.Instance;
        _metrics = new HareMetrics("streams", meterFactory);
        var connector = new StreamConnector(copy, _metrics, logger, time);
        _locator = new StreamLocator(connector, copy, logger, time);
        _producerConnections = new StreamConnectionPool(connector, copy.MaxProducersPerConnection);
        _consumerConnections = new StreamConnectionPool(connector, copy.MaxConsumersPerConnection);
        _context = new StreamEntityContext(
            copy,
            _locator,
            _producerConnections,
            _consumerConnections,
            new CompressionCodecs(copy.CompressionCodecs),
            _metrics,
            logger,
            time);
        var requests = new StreamTopology(_locator.GetConnectionAsync);
        Topology = requests;
        Offsets = requests;
    }

    /// <summary>Gets the operations that create, delete and describe streams.</summary>
    public IStreamTopology Topology { get; }

    /// <summary>Gets the access to stored consumer offsets.</summary>
    public IStreamOffsetStore Offsets { get; }

    /// <summary>Connects now instead of at the first use, which shows configuration errors early.</summary>
    public async Task ConnectAsync(CancellationToken cancellationToken = default) =>
        await _locator.GetConnectionAsync(cancellationToken).ConfigureAwait(false);

    /// <summary>Creates a producer and waits until the broker accepted it.</summary>
    public Task<StreamProducer> CreateProducerAsync(
        StreamProducerOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        return StartAsync(
            new StreamProducer(options, _context),
            cancellationToken);
    }

    /// <summary>
    /// Creates a producer for all partitions of a super stream. It does not wait for the partitions, so one that is not
    /// available does not keep the others from working.
    /// </summary>
    public async Task<SuperStreamProducer> CreateSuperStreamProducerAsync(
        SuperStreamProducerOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        var partitions =
            await Topology.GetPartitionsAsync(options.SuperStream, cancellationToken).ConfigureAwait(false);
        return await StartAsync(
                new SuperStreamProducer(options, partitions, Topology, _context),
                cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>Calls the handler for the messages of a stream until the returned consumer or the client is disposed.</summary>
    public Task<StreamConsumer> ConsumeAsync(
        StreamConsumerOptions options,
        StreamMessageHandler handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(handler);
        options.Validate();
        return StartAsync(
            new StreamConsumer(options, superStream: null, handler, _context),
            cancellationToken);
    }

    /// <summary>
    /// Calls the handler for the messages of all partitions of the super stream in
    /// <see cref="StreamConsumerOptions.Stream"/>. Messages of different partitions are handled at the same time.
    /// </summary>
    public async Task<SuperStreamConsumer> ConsumeSuperStreamAsync(
        StreamConsumerOptions options,
        StreamMessageHandler handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(handler);
        options.Validate();
        var partitions = await Topology.GetPartitionsAsync(options.Stream, cancellationToken).ConfigureAwait(false);
        return await StartAsync(
                new SuperStreamConsumer(options, partitions, Topology, handler, _context),
                cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>Closes all producers and consumers like their own dispose does, and then all connections.</summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(CloseCoreAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    private async Task<TEntity> StartAsync<TEntity>(
        TEntity entity,
        CancellationToken cancellationToken)
        where TEntity : IStreamEntity
    {
        try
        {
            Register(entity);
            await entity.StartAsync(cancellationToken).ConfigureAwait(false);
            return entity;
        }
        catch
        {
            await entity.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private void Register(IStreamEntity entity)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposal is not null, this);
            _entities.Add(entity);
        }

        _ = ForgetAfterCloseAsync(entity);
    }

    private async Task ForgetAfterCloseAsync(IStreamEntity entity)
    {
        await entity.Completion.ConfigureAwait(false);
        lock (_gate)
        {
            _entities.Remove(entity);
        }
    }

    private async Task CloseCoreAsync()
    {
        IStreamEntity[] entities;
        lock (_gate)
        {
            entities = [.. _entities];
        }

        await Task.WhenAll(entities.Select(entity => entity.DisposeAsync().AsTask())).ConfigureAwait(false);
        await _producerConnections.DisposeAsync().ConfigureAwait(false);
        await _consumerConnections.DisposeAsync().ConfigureAwait(false);
        await _locator.DisposeAsync().ConfigureAwait(false);
        _metrics.Dispose();
    }
}
