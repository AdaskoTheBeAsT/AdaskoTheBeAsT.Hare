using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// A consumer on one <see cref="Amqp091Channel"/>. It ends with the channel. Use
/// <see cref="Amqp091Client.ConsumeAsync"/> for a consumer that survives a lost connection.
/// </summary>
public sealed class Amqp091ChannelConsumer : IAmqp091Consumer
{
    private readonly ChannelSession _session;
    private readonly Amqp091ConsumerOptions _options;
    private readonly DeliveryQueue _queue;
    private readonly DeliveryWorker[] _workers;
    private readonly bool _isTracked;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseAsync disposes it after the last handler returned.")]
    private readonly CancellationTokenSource _handlerStop = new();

    private HareException? _closeReason;
    private Task _running = Task.CompletedTask;
    private Task? _disposal;

    internal Amqp091ChannelConsumer(
        ChannelSession session,
        Amqp091ConsumerOptions options,
        string consumerTag,
        Amqp091MessageHandler handler,
        IAmqp091Acknowledger acknowledger)
    {
        _session = session;
        _options = options;
        ConsumerTag = consumerTag;
        _isTracked = options.AcknowledgeMode != Amqp091AcknowledgeMode.None;
        _queue = new DeliveryQueue(options.Prefetch, options.Concurrency, trackSpace: !_isTracked);
        _workers = new DeliveryWorker[options.Concurrency];
        for (var i = 0; i < _workers.Length; i++)
        {
            _workers[i] = new DeliveryWorker(session, _queue, options, handler, acknowledger);
        }
    }

    public string ConsumerTag { get; }

    public string Queue => _options.Queue;

    public Task Completion => Volatile.Read(ref _running);

    public HareException? CloseReason => Volatile.Read(ref _closeReason);

    private ConnectionContext Connection => _session.Connection;

    /// <summary>
    /// Stops new deliveries, waits for the running handlers and gives the other messages back. After
    /// <see cref="Amqp091ClientOptions.CloseTimeout"/> it cancels the token of the handlers and waits once more.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_session.Gate)
        {
            _disposal ??= CloseAsync();
            return new ValueTask(_disposal);
        }
    }

    /// <summary>Starts the handlers after the broker accepted the consumer.</summary>
    internal void Start()
    {
        // A task per worker, so a handler that blocks its thread does not hold up the caller or the other workers.
        var token = _handlerStop.Token;
        Volatile.Write(
            ref _running,
            Task.WhenAll(_workers.Select(worker => Task.Run(() => worker.RunAsync(token), CancellationToken.None))));
    }

    /// <summary>Takes a message from the read loop, which holds the gate of the channel.</summary>
    internal ValueTask OnDeliveryAsync(in InboundMessage message)
    {
        if (!_isTracked)
        {
            if (_queue.TryEnqueue(message))
            {
                return _queue.WaitForSpaceAsync();
            }

            message.Release();
            return ValueTask.CompletedTask;
        }

        var settlements = _session.Deliveries.Settlements;
        if (settlements.IsRecovering)
        {
            message.Release();
            return ValueTask.CompletedTask;
        }

        settlements.Track(message.Method.DeliveryTag);
        if (!_queue.TryEnqueue(message))
        {
            GiveBack(message);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Gives waiting and later messages back because nobody will handle them. The caller holds the gate of the channel.
    /// </summary>
    internal void StopDeliveries()
    {
        foreach (var message in _queue.Complete(takeRest: true))
        {
            GiveBack(message);
        }
    }

    /// <summary>
    /// Asks the broker to stop. The consumer stays known until the answer, because messages can be on their way. The
    /// caller holds the gate of the channel.
    /// </summary>
    internal PendingRequest<bool>? SendCancel()
    {
        if (!_session.IsOpen
            || !_session.Deliveries.Contains(this))
        {
            return null;
        }

        var request = new PendingRequest<bool>(
            ChannelMethods.Cancel(ConsumerTag),
            (ref _) =>
            {
                _session.Deliveries.Remove(ConsumerTag);
                return true;
            });
        try
        {
            _session.Send(request);
            return request;
        }
        catch (ConnectionClosedException)
        {
            // The connection has just ended, and with it the consumer.
            return null;
        }
    }

    internal void OnCanceledByBroker()
    {
        _closeReason ??= new Amqp091BrokerException(
            $"The broker canceled the consumer of queue '{Queue}', for example because the queue was deleted.")
        {
            IsTransient = true,
        };
        EndDeliveries();
    }

    internal void OnChannelEnded(HareException reason)
    {
        if (reason is not ConnectionClosedException { IsClientInitiated: true })
        {
            _closeReason ??= reason;
        }

        EndDeliveries();
    }

    /// <summary>
    /// Ends the queue without the broker's help. Messages without acknowledgement go to the handlers, because the broker
    /// has forgotten them.
    /// </summary>
    private void EndDeliveries()
    {
        if (_isTracked)
        {
            StopDeliveries();
        }
        else
        {
            _queue.Complete(takeRest: false);
        }
    }

    private void GiveBack(in InboundMessage message)
    {
        if (_isTracked)
        {
            _session.TrySettle(MethodIds.BasicNack, message.Method.DeliveryTag, requeue: true);
        }

        message.Release();
    }

    private async Task CloseAsync()
    {
        PendingRequest<bool>? cancel;
        lock (_session.Gate)
        {
            cancel = SendCancel();
            if (_isTracked)
            {
                // After the cancel, so the broker does not send the same messages to this consumer again.
                StopDeliveries();
            }
            else
            {
                _queue.LiftLimit();
            }
        }

        if (cancel is not null)
        {
            Task answer = cancel.WaitAsync(
                Connection.Options.CloseTimeout,
                Connection.TimeProvider,
                CancellationToken.None);
            await answer.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        // Without acknowledgement the broker has forgotten the messages, so the handlers get all that arrived.
        _queue.Complete(takeRest: false);
        if (!await EndsInTimeAsync(Completion).ConfigureAwait(false))
        {
            lock (_session.Gate)
            {
                StopDeliveries();
            }

            var canceling = _handlerStop.CancelAsync();
            if (!await EndsInTimeAsync(Task.WhenAll(canceling, Completion)).ConfigureAwait(false))
            {
                Amqp091Log.HandlerAbandoned(Connection.Logger, ConsumerTag);
                return;
            }
        }

        _handlerStop.Dispose();
    }

    private async Task<bool> EndsInTimeAsync(Task task)
    {
        await task.WaitAsync(Connection.Options.CloseTimeout, Connection.TimeProvider, CancellationToken.None)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return task.IsCompleted;
    }
}
