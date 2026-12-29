using System;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Management;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>
/// An AMQP 1.0 client for RabbitMQ 4. It keeps one connection open, connects again after a loss, and owns its publishers
/// and consumers. Create one per application.
/// </summary>
public sealed class AmqpClient : IAsyncDisposable
{
    private readonly ConnectionSource _source;

    /// <summary>Creates a client. It connects with the first use.</summary>
    /// <param name="options">The settings.</param>
    /// <param name="loggerFactory">Creates the logger.</param>
    /// <param name="meterFactory">Creates the meter for the metrics.</param>
    /// <param name="timeProvider">Measures time.</param>
    public AmqpClient(
        AmqpClientOptions options,
        ILoggerFactory? loggerFactory = null,
        IMeterFactory? meterFactory = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        var context = new ClientContext(
            options.Copy(),
            timeProvider ?? TimeProvider.System,
            (loggerFactory ?? NullLoggerFactory.Instance).CreateLogger<AmqpClient>(),
            new HareMetrics("amqp", meterFactory));
        _source = new ConnectionSource(context);
        Management = new AmqpManagement(new ResilientManagementChannel(_source));
    }

    /// <summary>Gets the management operations. They wait for a connection when there is none.</summary>
    public IAmqpManagement Management { get; }

    /// <summary>Connects now instead of with the first use, so that wrong settings fail early.</summary>
    public async Task ConnectAsync(CancellationToken cancellationToken = default) =>
        await _source.GetConnectionAsync(cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Returns the open connection, waiting for it if necessary. Do not keep it, because it is replaced after a loss.
    /// </summary>
    public ValueTask<AmqpConnection> GetConnectionAsync(CancellationToken cancellationToken = default) =>
        _source.GetConnectionAsync(cancellationToken);

    /// <summary>Creates a publisher. Disposing the client closes it.</summary>
    /// <param name="options">The settings.</param>
    /// <param name="cancellationToken">Stops the attempt to attach.</param>
    public Task<AmqpPublisher> CreatePublisherAsync(
        AmqpPublisherOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        var publisher = new AmqpPublisher(_source, options);
        return _source.StartAsync(publisher, publisher.StartAsync, cancellationToken);
    }

    /// <summary>Starts to receive messages. Disposing the client closes the consumer.</summary>
    /// <param name="options">The settings.</param>
    /// <param name="handler">Processes the messages. It never runs on the thread that reads the connection.</param>
    /// <param name="cancellationToken">Stops the attempt to attach, not the consumer.</param>
    public Task<AmqpConsumer> ConsumeAsync(
        AmqpConsumerOptions options,
        AmqpMessageHandler handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(handler);
        options.Validate();
        var consumer = new AmqpConsumer(
            _source,
            options with
            {
                StreamFilter = [.. options.StreamFilter],
            },
            handler);
        return _source.StartAsync(consumer, consumer.StartAsync, cancellationToken);
    }

    /// <summary>
    /// Creates an RPC requester using RabbitMQ direct reply-to (or an explicit reply queue). Disposing the client
    /// closes it.
    /// </summary>
    public Task<AmqpRequester> CreateRequesterAsync(
        AmqpRequesterOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        var requester = new AmqpRequester(_source, options);
        return _source.StartAsync(requester, requester.StartAsync, cancellationToken);
    }

    /// <summary>
    /// Starts an RPC responder that consumes requests from a queue and replies to each request's <c>reply-to</c>
    /// address. Disposing the client closes it.
    /// </summary>
    public Task<AmqpResponder> CreateResponderAsync(
        AmqpResponderOptions options,
        AmqpRequestHandler handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(handler);
        options.Validate();
        var responder = new AmqpResponder(_source, options, handler);
        return _source.StartAsync(responder, responder.StartAsync, cancellationToken);
    }

    /// <summary>Declares a new AMQP 1.0 local transaction on the current connection.</summary>
    public async Task<AmqpTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default)
    {
        var connection = await _source.GetConnectionAsync(cancellationToken).ConfigureAwait(false);
        return await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Closes all consumers and publishers, then the connection, and waits until everything is released.</summary>
    public ValueTask DisposeAsync() => _source.DisposeAsync();
}
