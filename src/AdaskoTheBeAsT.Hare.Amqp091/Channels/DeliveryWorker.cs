using System;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>Runs the handler for one message after the other and settles them.</summary>
internal sealed class DeliveryWorker
{
    private const int MaxBatchSize = 64;

    private readonly ChannelSession _session;
    private readonly DeliveryQueue _queue;
    private readonly Amqp091ConsumerOptions _options;
    private readonly Amqp091MessageHandler _handler;
    private readonly Amqp091Delivery _delivery;
    private readonly ulong[]? _pendingAcks;
    private int _pendingAckCount;

    public DeliveryWorker(
        ChannelSession session,
        DeliveryQueue queue,
        Amqp091ConsumerOptions options,
        Amqp091MessageHandler handler,
        IAmqp091Acknowledger acknowledger)
    {
        _session = session;
        _queue = queue;
        _options = options;
        _handler = handler;
        if (queue.IsSingleWorker
            && options.AcknowledgeMode == Amqp091AcknowledgeMode.OnSuccess)
        {
            _pendingAcks = new ulong[MaxBatchSize];
            _delivery = new Amqp091Delivery(acknowledger, session.Connection.Frames.Abort, FlushPendingAcks);
        }
        else
        {
            _delivery = new Amqp091Delivery(acknowledger, session.Connection.Frames.Abort);
        }
    }

    public Task RunAsync(CancellationToken handlerToken) =>
        _queue.IsSingleWorker
            ? RunSingleWorkerAsync(handlerToken)
            : RunConcurrentWorkerAsync(handlerToken);

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The handler is user code. Its exceptions are logged, counted and settled by the options.")]
    private async Task RunSingleWorkerAsync(CancellationToken handlerToken)
    {
        var batch = new InboundMessage[MaxBatchSize];
        var batchLimit = MaxBatchSize;
        var maxAckBatch = Math.Min(MaxBatchSize, Math.Max(1, _options.Prefetch / 2));
        while (true)
        {
            var taken = _queue.TryDequeueBatch(batch.AsSpan(0, batchLimit), out var isCompleted);
            if (taken == 0)
            {
                FlushPendingAcks();
                if (isCompleted)
                {
                    return;
                }

                await _queue.WaitSingleAsync().ConfigureAwait(false);
                continue;
            }

            for (var i = 0; i < taken; i++)
            {
                var message = batch[i];
                batch[i] = default;
                if (!TryPrepareSingleMessage(in message, batch.AsSpan(i + 1, taken - i - 1), ref taken))
                {
                    continue;
                }

                Activity? activity = null;
                try
                {
                    _session.Connection.Metrics.Consumed();
                    _delivery.Assign(in message);
                    activity = StartProcessActivity();

                    await InvokeForBatchAsync(batch, i, ref taken, ref batchLimit, handlerToken).ConfigureAwait(false);
                    OnHandledSingle(maxAckBatch);
                }
                catch (Exception exception)
                {
                    FlushPendingAcks();
                    OnFailed(exception, activity, handlerToken);
                }
                finally
                {
                    activity?.Dispose();
                    _delivery.Clear();
                    message.Release();
                }
            }
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The handler is user code. Its exceptions are logged, counted and settled by the options.")]
    private async Task RunConcurrentWorkerAsync(CancellationToken handlerToken)
    {
        while (true)
        {
            await _queue.WaitAsync().ConfigureAwait(false);
            if (!_queue.TryDequeue(out var message))
            {
                return;
            }

            Activity? activity = null;
            try
            {
                if (!IsWaiting(message.Method.DeliveryTag))
                {
                    continue;
                }

                _session.Connection.Metrics.Consumed();
                _delivery.Assign(in message);
                if (HareTracing.HasListeners)
                {
                    activity = Amqp091Tracing.StartProcess(_options.Queue, _delivery);
                }

                await _handler(_delivery, handlerToken).ConfigureAwait(false);
                OnHandled();
            }
            catch (Exception exception)
            {
                OnFailed(exception, activity, handlerToken);
            }
            finally
            {
                activity?.Dispose();
                _delivery.Clear();
                message.Release();
            }
        }
    }

    private ValueTask InvokeForBatchAsync(
        InboundMessage[] batch,
        int currentIndex,
        ref int taken,
        ref int batchLimit,
        CancellationToken handlerToken)
    {
        var task = _handler(_delivery, handlerToken);
        if (task.IsCompleted)
        {
            batchLimit = Math.Min(MaxBatchSize, batchLimit * 2);
            return task;
        }

        FlushPendingAcks();
        if (currentIndex + 1 < taken)
        {
            var remaining = batch.AsSpan(currentIndex + 1, taken - currentIndex - 1);
            if (_queue.TryReturnUnstarted(remaining))
            {
                remaining.Clear();
            }
            else
            {
                ReleaseRemaining(remaining);
            }

            taken = currentIndex + 1;
        }

        batchLimit = 1;
        return task;
    }

    /// <summary>Tells whether the message still belongs to this channel. A recover takes waiting messages back.</summary>
    private bool IsWaiting(ulong deliveryTag)
    {
        if (_options.AcknowledgeMode == Amqp091AcknowledgeMode.None)
        {
            return true;
        }

        if (!_session.NeedsOutstandingCheck)
        {
            return true;
        }

        lock (_session.Gate)
        {
            return _session.Deliveries.Settlements.IsOutstanding(deliveryTag);
        }
    }

    private void OnHandled()
    {
        if (_options.AcknowledgeMode == Amqp091AcknowledgeMode.OnSuccess
            && !_delivery.IsSettled)
        {
            _session.TrySettle(MethodIds.BasicAck, _delivery.DeliveryTag, requeue: false);
        }
    }

    private void OnHandledSingle(int maxAckBatch)
    {
        if (_pendingAcks is null
            || _delivery.IsSettled)
        {
            return;
        }

        _pendingAcks[_pendingAckCount++] = _delivery.DeliveryTag;
        if (_pendingAckCount >= maxAckBatch)
        {
            FlushPendingAcks();
        }
    }

    private void FlushPendingAcks()
    {
        var count = _pendingAckCount;
        if (count == 0
            || _pendingAcks is null)
        {
            return;
        }

        _pendingAckCount = 0;
        _session.TryAckBatch(_pendingAcks.AsSpan(0, count));
    }

    private void AbortBatch(
        in InboundMessage current,
        Span<InboundMessage> remaining)
    {
        FlushPendingAcks();
        GiveBack(in current);
        ReleaseRemaining(remaining);
    }

    private void ReleaseRemaining(Span<InboundMessage> items)
    {
        for (var i = 0; i < items.Length; i++)
        {
            GiveBack(in items[i]);
        }

        items.Clear();
    }

    private void GiveBack(in InboundMessage message)
    {
        if (_options.AcknowledgeMode != Amqp091AcknowledgeMode.None)
        {
            _session.TrySettle(MethodIds.BasicNack, message.Method.DeliveryTag, requeue: true);
        }

        message.Release();
    }

    private Activity? StartProcessActivity() =>
        HareTracing.HasListeners ? Amqp091Tracing.StartProcess(_options.Queue, _delivery) : null;

    private bool TryPrepareSingleMessage(
        in InboundMessage message,
        Span<InboundMessage> remaining,
        ref int taken)
    {
        if (_queue.IsDiscarded)
        {
            AbortBatch(in message, remaining);
            taken = 0;
            return false;
        }

        _queue.ReleaseSpace();
        if (!IsWaiting(message.Method.DeliveryTag))
        {
            message.Release();
            return false;
        }

        return true;
    }

    private void OnFailed(
        Exception exception,
        Activity? activity,
        CancellationToken handlerToken)
    {
        // A handler that obeys the token of a closing consumer has not failed. The message goes back.
        var isStopped = exception is OperationCanceledException && handlerToken.IsCancellationRequested;
        if (!isStopped)
        {
            HareTracing.RecordError(activity, exception);
            _session.Connection.Metrics.HandlerFailed();
            Amqp091Log.HandlerFailed(
                _session.Connection.Logger,
                _delivery.ConsumerTag,
                _delivery.RoutingKey,
                exception);
        }

        if (_options.AcknowledgeMode != Amqp091AcknowledgeMode.OnSuccess
            || _delivery.IsSettled)
        {
            return;
        }

        if (isStopped)
        {
            _session.TrySettle(MethodIds.BasicNack, _delivery.DeliveryTag, requeue: true);
        }
        else
        {
            _session.TrySettle(
                MethodIds.BasicReject,
                _delivery.DeliveryTag,
                _options.OnHandlerError == Amqp091HandlerErrorAction.Requeue);
        }
    }
}
