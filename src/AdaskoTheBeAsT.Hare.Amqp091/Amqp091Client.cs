using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Resilience;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// The entry point. It keeps one connection open, connects again after a loss, and owns the publishers and consumers
/// that it creates. One instance per application is enough, and it can be used from several threads.
/// </summary>
public sealed class Amqp091Client : IAsyncDisposable
{
    private readonly Amqp091ClientOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;

    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP002:Dispose member",
        Justification = "CloseAsync disposes it after the last connection was closed.")]
    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP006:Implement IDisposable",
        Justification = "The class implements IAsyncDisposable.")]
    private readonly HareMetrics _metrics;

    private readonly Amqp091Connector _connector;
    private readonly ConnectionSupervisor<Amqp091Connection> _supervisor;
    private readonly Lock _gate = new();
    private readonly HashSet<IAsyncDisposable> _children = [];
    private Task? _disposal;

    /// <summary>Creates a client. It connects on first use.</summary>
    /// <param name="options">The settings. Later changes to them have no effect.</param>
    /// <param name="loggerFactory">Creates the logger.</param>
    /// <param name="meterFactory">Creates the meter for the counters.</param>
    /// <param name="timeProvider">Measures timeouts and delays.</param>
    public Amqp091Client(
        Amqp091ClientOptions options,
        ILoggerFactory? loggerFactory = null,
        IMeterFactory? meterFactory = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options with
        {
            Endpoints = [.. options.Endpoints],
            SaslMechanisms = [.. options.SaslMechanisms],
        };
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = (loggerFactory ?? NullLoggerFactory.Instance).CreateLogger<Amqp091Client>();
        _metrics = new HareMetrics("amqp091", meterFactory);
        _connector = new Amqp091Connector(_options, _timeProvider, _logger, _metrics);
        _supervisor = new ConnectionSupervisor<Amqp091Connection>(
            ConnectOnceAsync,
            _options.ReconnectPolicy,
            _timeProvider,
            _logger);
    }

    /// <summary>
    /// Connects now instead of on first use. It fails only when the <see cref="Amqp091ClientOptions.ReconnectPolicy"/>
    /// gives up, for example because of a wrong password.
    /// </summary>
    public async Task ConnectAsync(CancellationToken cancellationToken = default) =>
        await GetConnectionAsync(cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Returns the open connection for work on channels. It belongs to the client, which replaces it when it is lost.
    /// </summary>
    public ValueTask<Amqp091Connection> GetConnectionAsync(CancellationToken cancellationToken = default) =>
        _supervisor.GetAsync(cancellationToken);

    /// <summary>Creates a publisher with its own channel.</summary>
    [SuppressMessage(
        "Reliability",
        "CA2000:Dispose objects before losing scope",
        Justification = "The caller gets the publisher, and the client disposes it at the latest.")]
    public Amqp091Publisher CreatePublisher(Amqp091PublisherOptions? options = null)
    {
        options ??= new Amqp091PublisherOptions();
        options.Validate();
        return Own(
            new Amqp091Publisher(
                new ChannelSource(GetConnectionAsync, options.ToChannelOptions()),
                options.RepublishUnconfirmed,
                Forget));
    }

    /// <summary>
    /// Starts a consumer with its own channel. The returned task finishes after the first subscription, and fails when
    /// that is impossible, for example because the queue does not exist. While another connection or consumer uses
    /// the queue exclusively, it keeps trying until the queue is free or the token is canceled.
    /// </summary>
    [SuppressMessage(
        "Reliability",
        "CA2000:Dispose objects before losing scope",
        Justification = "The caller gets the consumer, and the client disposes it at the latest.")]
    public async Task<Amqp091Consumer> ConsumeAsync(
        Amqp091ConsumerOptions options,
        Amqp091MessageHandler handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(handler);
        options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        var consumer = Own(
            new Amqp091Consumer(
                GetConnectionAsync,
                options,
                handler,
                _options.ReconnectPolicy,
                _timeProvider,
                _logger,
                Forget));
        await consumer.StartAsync(cancellationToken).ConfigureAwait(false);
        return consumer;
    }

    /// <summary>
    /// Declares or removes queues, exchanges and bindings on a channel that is closed afterwards. For what must exist
    /// after every connect use <see cref="Amqp091ClientOptions.Topology"/>.
    /// </summary>
    public async Task ConfigureTopologyAsync(
        Func<IAmqp091Topology, CancellationToken, ValueTask> configure,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var connection = await GetConnectionAsync(cancellationToken).ConfigureAwait(false);
        await ConfigureAsync(connection, configure, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Closes the consumers and publishers, then the connection. It returns when no socket, task or timer is left,
    /// except for a handler that ignores its cancellation token.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(CloseAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    private static async Task ConfigureAsync(
        Amqp091Connection connection,
        Func<IAmqp091Topology, CancellationToken, ValueTask> configure,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var channel = await connection
            .OpenChannelAsync(
                new Amqp091ChannelOptions
                {
                    PublisherConfirms = false,
                },
                cancellationToken)
            .ConfigureAwait(false);
        await using (channel.ConfigureAwait(false))
        {
            // The function belongs to the application and may ignore the token, which must not block a close.
            await configure(channel, cancellationToken)
                .AsTask()
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private async Task<Amqp091Connection> ConnectOnceAsync(CancellationToken cancellationToken)
    {
        var connection = await _connector.ConnectAsync(cancellationToken).ConfigureAwait(false);
        if (_options.Topology is not { } topology)
        {
            return connection;
        }

        try
        {
            await ConfigureAsync(connection, topology, cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private TChild Own<TChild>(TChild child)
        where TChild : class, IAsyncDisposable
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposal is not null, this);
            _children.Add(child);
            return child;
        }
    }

    private void Forget(IAsyncDisposable child)
    {
        lock (_gate)
        {
            _children.Remove(child);
        }
    }

    private async Task CloseAsync()
    {
        IAsyncDisposable[] children;
        lock (_gate)
        {
            children = [.. _children];
        }

        await Task.WhenAll(children.Select(child => child.DisposeAsync().AsTask())).ConfigureAwait(false);
        await _supervisor.DisposeAsync().ConfigureAwait(false);
        _metrics.Dispose();
    }
}
