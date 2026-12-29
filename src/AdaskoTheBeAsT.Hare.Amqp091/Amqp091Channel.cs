using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// A channel of an <see cref="Amqp091Connection"/>. All members can be used from several threads. An error of the
/// broker closes only this channel, and a closed channel cannot be opened again.
/// </summary>
public sealed class Amqp091Channel
    : IAsyncDisposable,
        IAmqp091Topology,
        IAmqp091Publisher,
        IAmqp091Acknowledger
{
    private readonly ChannelSession _session;
    private readonly Action<Amqp091Channel> _onDisposed;
    private readonly Lock _gate = new();
    private Task? _disposal;

    internal Amqp091Channel(
        ChannelSession session,
        Action<Amqp091Channel> onDisposed)
    {
        _session = session;
        _onDisposed = onDisposed;
    }

    public int Number => _session.Number;

    public bool IsOpen => _session.IsOpen;

    /// <summary>Gets why the channel is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason => _session.CloseReason;

    /// <summary>Gets a task that finishes, without an error, when the channel can no longer be used.</summary>
    public Task Completion => _session.Ended;

    internal PublishPipeline Publishes => _session.Publishes;

    public ValueTask PublishAsync(
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        Amqp091Properties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        var message = new Amqp091OutgoingMessage(exchange, routingKey, body, properties, mandatory);
        return HareTracing.HasListeners
            ? PublishTracedAsync(message, cancellationToken)
            : _session.Publishes.PublishAsync(message, cancellationToken);
    }

    public ValueTask PublishAsync(
        ReadOnlyMemory<Amqp091OutgoingMessage> messages,
        CancellationToken cancellationToken = default) =>
        HareTracing.HasListeners
            ? PublishBatchTracedAsync(messages, cancellationToken)
            : _session.Publishes.PublishAsync(messages, cancellationToken);

    /// <summary>Limits the messages that the broker sends before earlier ones are settled.</summary>
    /// <param name="prefetchCount">The limit, or zero for none.</param>
    /// <param name="global">
    /// Whether the limit is shared by all consumers of the channel. Otherwise it counts for each later consumer. Quorum
    /// queues do not support the shared limit.
    /// </param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    public Task QosAsync(
        ushort prefetchCount,
        bool global = false,
        CancellationToken cancellationToken = default) =>
        _session.CallAsync(ChannelMethods.Qos(prefetchCount, global), cancellationToken);

    /// <summary>Starts a consumer that lives as long as this channel.</summary>
    public async Task<Amqp091ChannelConsumer> ConsumeAsync(
        Amqp091ConsumerOptions options,
        Amqp091MessageHandler handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(handler);
        options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        var consumer = new Amqp091ChannelConsumer(
            _session,
            options,
            options.ConsumerTag ?? $"hare-{Guid.NewGuid():N}",
            handler,
            this);
        try
        {
            await SubscribeAsync(consumer, options, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            lock (_session.Gate)
            {
                consumer.StopDeliveries();
            }

            throw;
        }

        consumer.Start();
        return consumer;
    }

    /// <summary>
    /// Fetches one message, or returns <see langword="null"/> when the queue is empty. A consumer is much faster for
    /// more than a few messages.
    /// </summary>
    /// <param name="queue">The queue.</param>
    /// <param name="noAck">Whether the broker counts the message as acknowledged when it sends it.</param>
    /// <param name="cancellationToken">Stops the waiting. A message that arrives later goes back to the queue.</param>
    public Task<Amqp091GetResult?> GetAsync(
        string queue,
        bool noAck = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return _session.CallAsync(
            new PendingGet(ChannelMethods.Get(queue, noAck), noAck, late => OnLateMessage(late, noAck)),
            cancellationToken);
    }

    public void Ack(
        ulong deliveryTag,
        bool multiple = false) =>
        _session.Settle(MethodIds.BasicAck, deliveryTag, multiple, requeue: false);

    public void Nack(
        ulong deliveryTag,
        bool multiple = false,
        bool requeue = true) =>
        _session.Settle(MethodIds.BasicNack, deliveryTag, multiple, requeue);

    public void Reject(
        ulong deliveryTag,
        bool requeue = true) =>
        _session.Settle(MethodIds.BasicReject, deliveryTag, multiple: false, requeue);

    /// <summary>
    /// Asks the broker to deliver every unsettled message again. The earlier deliveries can no longer be settled.
    /// </summary>
    public Task RecoverAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var settlements = _session.Deliveries.Settlements;
        var request = new PendingRequest<bool>(
            ChannelMethods.Recover(),
            (ref _) =>
            {
                settlements.EndRecovery();
                return true;
            });
        lock (_session.Gate)
        {
            _session.Send(request);
            _session.MarkExternalSettlement();
            settlements.BeginRecovery();
        }

        return _session.WaitAsync(request, cancellationToken);
    }

    /// <summary>
    /// Switches the channel to transactions. Messages and settlements take effect with <see cref="TxCommitAsync"/>. The
    /// channel must be opened without publisher confirms.
    /// </summary>
    public Task TxSelectAsync(CancellationToken cancellationToken = default)
    {
        if (_session.Publishes.HasConfirms)
        {
            throw new InvalidOperationException(
                $"Transactions need a channel with {nameof(Amqp091ChannelOptions.PublisherConfirms)} set to false.");
        }

        var settlements = _session.Deliveries.Settlements;
        return SendTransactionAsync(ChannelMethods.TxSelect(), settlements.BeginTransaction, cancellationToken);
    }

    public Task TxCommitAsync(CancellationToken cancellationToken = default) =>
        SendTransactionAsync(
            ChannelMethods.TxCommit(),
            _session.Deliveries.Settlements.CommitTransaction,
            cancellationToken);

    /// <summary>
    /// Drops the messages of the transaction. Its settlements are undone too, so the deliveries must be settled again.
    /// </summary>
    public Task TxRollbackAsync(CancellationToken cancellationToken = default) =>
        SendTransactionAsync(
            ChannelMethods.TxRollback(),
            _session.Deliveries.Settlements.RollbackTransaction,
            cancellationToken);

    public Task<Amqp091QueueInfo> QueueDeclareAsync(
        string queue,
        bool durable = true,
        bool exclusive = false,
        bool autoDelete = false,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return DeclareQueueAsync(
            TopologyMethods.QueueDeclare(queue, passive: false, durable, exclusive, autoDelete, arguments),
            cancellationToken);
    }

    public Task<Amqp091QueueInfo> QueueDeclarePassiveAsync(
        string queue,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return DeclareQueueAsync(
            TopologyMethods.QueueDeclare(
                queue,
                passive: true,
                durable: false,
                exclusive: false,
                autoDelete: false,
                arguments: null),
            cancellationToken);
    }

    public Task QueueBindAsync(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        return _session.CallAsync(
            TopologyMethods.QueueBind(queue, exchange, routingKey, arguments),
            cancellationToken);
    }

    public Task QueueUnbindAsync(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        return _session.CallAsync(
            TopologyMethods.QueueUnbind(queue, exchange, routingKey, arguments),
            cancellationToken);
    }

    public Task<long> QueuePurgeAsync(
        string queue,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return CountAsync(TopologyMethods.QueuePurge(queue), cancellationToken);
    }

    public Task<long> QueueDeleteAsync(
        string queue,
        bool ifUnused = false,
        bool ifEmpty = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return CountAsync(TopologyMethods.QueueDelete(queue, ifUnused, ifEmpty), cancellationToken);
    }

    public Task ExchangeDeclareAsync(
        string exchange,
        string type,
        bool durable = true,
        bool autoDelete = false,
        bool isInternal = false,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(type);
        return _session.CallAsync(
            TopologyMethods.ExchangeDeclare(exchange, type, passive: false, durable, autoDelete, isInternal, arguments),
            cancellationToken);
    }

    public Task ExchangeDeclarePassiveAsync(
        string exchange,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        return _session.CallAsync(
            TopologyMethods.ExchangeDeclare(
                exchange,
                Amqp091ExchangeType.Direct,
                passive: true,
                durable: false,
                autoDelete: false,
                isInternal: false,
                arguments: null),
            cancellationToken);
    }

    public Task ExchangeBindAsync(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(routingKey);
        return _session.CallAsync(
            TopologyMethods.ExchangeBind(destination, source, routingKey, arguments),
            cancellationToken);
    }

    public Task ExchangeUnbindAsync(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(routingKey);
        return _session.CallAsync(
            TopologyMethods.ExchangeUnbind(destination, source, routingKey, arguments),
            cancellationToken);
    }

    public Task ExchangeDeleteAsync(
        string exchange,
        bool ifUnused = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        return _session.CallAsync(TopologyMethods.ExchangeDelete(exchange, ifUnused), cancellationToken);
    }

    /// <summary>
    /// Closes the consumers, waits for open confirms and closes the channel. Each step is limited by
    /// <see cref="Amqp091ClientOptions.CloseTimeout"/>.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(CloseAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    private async ValueTask PublishTracedAsync(
        Amqp091OutgoingMessage message,
        CancellationToken cancellationToken)
    {
        using var activity = Amqp091Tracing.StartPublish(in message);
        var traced = Amqp091Tracing.WithTraceContext(activity, in message);
        try
        {
            await _session.Publishes.PublishAsync(traced, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async ValueTask PublishBatchTracedAsync(
        ReadOnlyMemory<Amqp091OutgoingMessage> messages,
        CancellationToken cancellationToken)
    {
        using var activity = Amqp091Tracing.StartPublishBatch(messages.Span);
        var traced = Amqp091Tracing.WithTraceContext(activity, messages);
        try
        {
            await _session.Publishes.PublishAsync(traced, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            HareTracing.RecordError(activity, exception);
            throw;
        }
    }

    private async Task CloseAsync()
    {
        Amqp091ChannelConsumer[] consumers;
        lock (_session.Gate)
        {
            consumers = _session.Deliveries.Stop();
        }

        await Task.WhenAll(consumers.Select(consumer => consumer.DisposeAsync().AsTask())).ConfigureAwait(false);
        var timeout = _session.Connection.Options.CloseTimeout;
        await _session.Publishes.DrainAsync(timeout).ConfigureAwait(false);
        await _session.CloseAsync(timeout).ConfigureAwait(false);
        _onDisposed(this);
    }

    private async Task SubscribeAsync(
        Amqp091ChannelConsumer consumer,
        Amqp091ConsumerOptions options,
        CancellationToken cancellationToken)
    {
        var noAck = options.AcknowledgeMode == Amqp091AcknowledgeMode.None;
        var qos = new PendingRequest<bool>(
            ChannelMethods.Qos(options.Prefetch, global: false),
            static (ref _) => true);
        var consume = new PendingRequest<bool>(
            ChannelMethods.Consume(options.Queue, consumer.ConsumerTag, noAck, options.Exclusive, options.Arguments),
            static (ref _) => true,
            _ => consumer.SendCancel());
        lock (_session.Gate)
        {
            _session.ThrowIfClosed();
            _session.Deliveries.Add(consumer);
            try
            {
                // One lock for both, because the limit counts for the next consumer, whoever that is.
                if (!noAck)
                {
                    _session.Send(qos);
                }

                _session.Send(consume);
            }
            catch
            {
                _session.Deliveries.Remove(consumer.ConsumerTag);
                throw;
            }
        }

        var waiting = _session.WaitAsync(consume, cancellationToken);
        if (!noAck)
        {
            await Task.WhenAll(_session.WaitAsync(qos, cancellationToken), waiting).ConfigureAwait(false);
        }

        await waiting.ConfigureAwait(false);
    }

    private void OnLateMessage(
        Amqp091GetResult? late,
        bool noAck)
    {
        if (late is null)
        {
            return;
        }

        if (noAck)
        {
            Amqp091Log.LateMessageLost(_session.Connection.Logger);
        }
        else
        {
            _session.TrySettle(MethodIds.BasicNack, late.DeliveryTag, requeue: true);
        }
    }

    /// <summary>Sends a transaction method and changes the settlements in the same step.</summary>
    private Task<bool> SendTransactionAsync(
        MethodCall call,
        Action apply,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(apply);
        cancellationToken.ThrowIfCancellationRequested();
        var request = new PendingRequest<bool>(call, static (ref _) => true);
        lock (_session.Gate)
        {
            _session.Send(request);
            apply();
        }

        return _session.WaitAsync(request, cancellationToken);
    }

    private Task<Amqp091QueueInfo> DeclareQueueAsync(
        MethodCall call,
        CancellationToken cancellationToken) =>
        _session.CallAsync(
            new PendingRequest<Amqp091QueueInfo>(
                call,
                static (ref reader) =>
                    new Amqp091QueueInfo(reader.ReadShortString(), reader.ReadUInt32(), reader.ReadUInt32())),
            cancellationToken);

    private Task<long> CountAsync(
        MethodCall call,
        CancellationToken cancellationToken) =>
        _session.CallAsync(
            new PendingRequest<long>(call, static (ref reader) => reader.ReadUInt32()),
            cancellationToken);
}
