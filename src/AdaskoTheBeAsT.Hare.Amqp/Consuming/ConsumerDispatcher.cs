using System;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>
/// Runs the message handler. The links put messages into its queue, which is bounded by the link credit. It outlives
/// the links, so a reconnect does not start more handlers than configured.
/// </summary>
internal sealed class ConsumerDispatcher : IAsyncDisposable
{
    private const long NoOffset = -1;
    private const int MaxBatchSize = 64;

    private readonly ClientContext _context;
    private readonly AmqpConsumerOptions _options;
    private readonly AmqpMessageHandler _handler;
    private readonly Lock _gate = new();
    private readonly DeliveryRingBuffer _queue;
    private readonly AsyncSignal? _signal;
    private readonly CreditGate? _arrivals;
    private readonly CancellationTokenSource _handlerStop = new();
    private readonly Task _workers;
    private long _lastOffset = NoOffset;
    private volatile bool _isStopped;

    public ConsumerDispatcher(
        ClientContext context,
        AmqpConsumerOptions options,
        AmqpMessageHandler handler)
    {
        _context = context;
        _options = options;
        _handler = handler;
        _queue = new DeliveryRingBuffer(Math.Min(128, Math.Max(16, options.Credit)));
        if (options.Concurrency == 1)
        {
            _signal = new AsyncSignal();
            _workers = Task.Run(RunSingleWorkerAsync, CancellationToken.None);
        }
        else
        {
            _arrivals = new CreditGate(initialCredit: 0);
            var workers = new Task[options.Concurrency];
            for (var i = 0; i < workers.Length; i++)
            {
                workers[i] = Task.Run(RunConcurrentWorkerAsync, CancellationToken.None);
            }

            _workers = Task.WhenAll(workers);
        }
    }

    /// <summary>
    /// Gets where a stream consumer goes on, or <see langword="null"/> when it got nothing or the queue is no stream.
    /// </summary>
    public long? ResumeOffset
    {
        get
        {
            var last = Volatile.Read(ref _lastOffset);
            return last == NoOffset ? null : last + 1;
        }
    }

    /// <summary>Queues a message. Returns <see langword="false"/> when the consumer takes no more.</summary>
    public bool TryAdd(in QueuedDelivery delivery)
    {
        bool shouldSignal;
        lock (_gate)
        {
            if (_isStopped)
            {
                return false;
            }

            shouldSignal = _queue.Count == 0;
            _queue.Enqueue(delivery);
        }

        if (_signal is not null)
        {
            if (shouldSignal)
            {
                _signal.Set();
            }
        }
        else
        {
            _arrivals!.Release();
        }

        return true;
    }

    /// <summary>Forgets the queued messages of a closed link, because the broker delivers them again.</summary>
    public void Drop(ConsumerLink link)
    {
        lock (_gate)
        {
            _queue.Drop(link);
        }
    }

    /// <summary>
    /// Gives the queued messages back to the broker and waits for the running handlers. When they take too long, their
    /// token is canceled.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        ReleaseQueue();
        var timeout = _context.Options.CloseTimeout;
        await _workers.WaitAsync(timeout, _context.TimeProvider, CancellationToken.None)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!_workers.IsCompleted)
        {
            await Task.WhenAll(_handlerStop.CancelAsync(), _workers)
                .WaitAsync(timeout, _context.TimeProvider, CancellationToken.None)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        if (_workers.IsCompleted)
        {
            _handlerStop.Dispose();
        }
        else
        {
            AmqpLog.HandlerIgnoredCancellation(_context.Logger, _options.Queue);
        }
    }

    private static bool TryParse(
        in QueuedDelivery queued,
        out AmqpMessageView message)
    {
        try
        {
            message = AmqpMessageView.Parse(queued.Message.Encoded);
            return true;
        }
        catch (HareProtocolException exception)
        {
            queued.Message.Block.Release();
            queued.Link.Session.Frames.Abort(exception);
            message = default;
            return false;
        }
    }

    private static void ReleaseQueued(in QueuedDelivery delivery)
    {
        delivery.Message.Block.Release();
        delivery.Link.Settle(delivery.Message.DeliveryId, SettleAction.Release);
    }

    private static void ReleaseRemaining(Span<QueuedDelivery> items)
    {
        for (var i = 0; i < items.Length; i++)
        {
            ReleaseQueued(items[i]);
        }

        items.Clear();
    }

    private static void AbortBatch(
        in QueuedDelivery current,
        Span<QueuedDelivery> remaining,
        ref PendingAccepts pending)
    {
        pending.Flush();
        ReleaseQueued(current);
        ReleaseRemaining(remaining);
    }

    private void ReleaseQueue()
    {
        QueuedDelivery[] released;
        lock (_gate)
        {
            if (_isStopped)
            {
                return;
            }

            _isStopped = true;
            released = _queue.DrainAll();
        }

        if (_signal is not null)
        {
            _signal.Set();
        }
        else
        {
            // One signal per worker, so that each of them sees the end.
            _arrivals!.Release(_options.Concurrency);
        }

        foreach (var delivery in released)
        {
            ReleaseQueued(delivery);
        }
    }

    private bool TryTake(
        out QueuedDelivery delivery,
        out bool isStopped)
    {
        lock (_gate)
        {
            isStopped = _isStopped;
            return _queue.TryDequeue(out delivery);
        }
    }

    private int TryTakeBatch(
        Span<QueuedDelivery> destination,
        out bool isStopped)
    {
        lock (_gate)
        {
            isStopped = _isStopped;
            return _queue.DequeueBatch(destination);
        }
    }

    private void ReturnUnstarted(Span<QueuedDelivery> items)
    {
        bool releaseAll;
        lock (_gate)
        {
            releaseAll = _isStopped;
            if (!releaseAll)
            {
                for (var i = items.Length - 1; i >= 0; i--)
                {
                    var item = items[i];
                    if (item.Link.IsOpen)
                    {
                        _queue.PushFront(item);
                    }
                    else
                    {
                        item.Message.Block.Release();
                    }
                }
            }
        }

        if (releaseAll)
        {
            ReleaseRemaining(items);
            return;
        }

        items.Clear();
    }

    private bool TryPrepareDelivery(
        in QueuedDelivery queued,
        bool isPreSettled,
        bool isManual,
        ref AmqpDelivery delivery,
        ref PendingAccepts pending)
    {
        if (!queued.Link.IsOpen)
        {
            queued.Message.Block.Release();
            return false;
        }

        if (queued.Link.IsTimedOut(queued.Message.DeliveryId))
        {
            pending.Flush();
            AmqpLog.MessageTimedOut(_context.Logger, _options.Queue);
            ReleaseQueued(queued);
            return false;
        }

        if (!TryParse(queued, out var message))
        {
            return false;
        }

        if (isManual)
        {
            delivery = new AmqpDelivery(isPreSettled);
        }

        delivery.Open(queued.Link, queued.Message.DeliveryId, message);
        if (queued.Link.HasRecovery)
        {
            queued.Link.BindActiveDelivery(queued.Message.DeliveryId, delivery);
        }

        RememberOffset(in message);
        _context.Metrics.Consumed();
        return true;
    }

    private ValueTask InvokeForBatchAsync(
        AmqpDelivery delivery,
        QueuedDelivery[] batch,
        int currentIndex,
        ref int taken,
        ref PendingAccepts pending,
        ref int batchLimit)
    {
        var task = _handler(delivery, _handlerStop.Token);
        if (task.IsCompleted)
        {
            batchLimit = Math.Min(MaxBatchSize, batchLimit * 2);
            return task;
        }

        pending.Flush();
        if (currentIndex + 1 < taken)
        {
            ReturnUnstarted(batch.AsSpan(currentIndex + 1, taken - currentIndex - 1));
            taken = currentIndex + 1;
        }

        batchLimit = 1;
        return task;
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The handler is foreign code. Its failures are logged and settled by the configured rule.")]
    private async Task RunSingleWorkerAsync()
    {
        var isPreSettled = _options.SettleMode == AmqpSettleMode.PreSettled;
        var isManual = _options.SettleMode == AmqpSettleMode.Manual;
        var maxSettleBatch = Math.Min(MaxBatchSize, Math.Max(1, _options.Credit / 2));
        var delivery = new AmqpDelivery(isPreSettled);
        var batch = new QueuedDelivery[MaxBatchSize];
        var batchLimit = MaxBatchSize;
        var pending = default(PendingAccepts);

        while (true)
        {
            var taken = TryTakeBatch(batch.AsSpan(0, batchLimit), out var isStopped);
            if (taken == 0)
            {
                pending.Flush();
                if (isStopped)
                {
                    return;
                }

                await _signal!.WaitAsync().ConfigureAwait(false);
                continue;
            }

            for (var i = 0; i < taken; i++)
            {
                var queued = batch[i];
                batch[i] = default;
                if (!TryPrepareSingleDelivery(
                        in queued,
                        batch.AsSpan(i + 1, taken - i - 1),
                        ref taken,
                        ref delivery,
                        ref pending))
                {
                    continue;
                }

                var activity = StartProcessActivity(delivery);
                try
                {
                    await InvokeForBatchAsync(delivery, batch, i, ref taken, ref pending, ref batchLimit)
                        .ConfigureAwait(false);
                    CompleteHandledDelivery(in queued, delivery, isManual, maxSettleBatch, ref pending);
                }
                catch (Exception exception)
                {
                    pending.Flush();
                    OnHandlerFailed(delivery, exception, activity);
                }
                finally
                {
                    activity?.Dispose();
                }

                delivery.CloseContent();
                queued.Message.Block.Release();
            }
        }
    }

    private Activity? StartProcessActivity(AmqpDelivery delivery) =>
        HareTracing.HasListeners ? AmqpTracing.StartProcess(_options.Queue, delivery) : null;

    private bool TryPrepareSingleDelivery(
        in QueuedDelivery queued,
        Span<QueuedDelivery> remaining,
        ref int taken,
        ref AmqpDelivery delivery,
        ref PendingAccepts pending)
    {
        if (_isStopped)
        {
            AbortBatch(in queued, remaining, ref pending);
            taken = 0;
            return false;
        }

        return TryPrepareDelivery(
            in queued,
            _options.SettleMode == AmqpSettleMode.PreSettled,
            _options.SettleMode == AmqpSettleMode.Manual,
            ref delivery,
            ref pending);
    }

    private void CompleteConcurrentDelivery(
        AmqpDelivery delivery,
        bool isManual)
    {
        if (delivery.IsTimedOut)
        {
            AmqpLog.MessageTimedOut(_context.Logger, _options.Queue);
        }

        if (!isManual)
        {
            delivery.TrySettle(SettleAction.Accept);
        }
    }

    private void CompleteHandledDelivery(
        in QueuedDelivery queued,
        AmqpDelivery delivery,
        bool isManual,
        int maxSettleBatch,
        ref PendingAccepts pending)
    {
        if (delivery.IsTimedOut)
        {
            AmqpLog.MessageTimedOut(_context.Logger, _options.Queue);
        }

        if (!isManual
            && delivery.TryClaimSettlement())
        {
            if (queued.Link.HasRecovery)
            {
                pending.Flush();
                queued.Link.Settle(queued.Message.DeliveryId, SettleAction.Accept, annotations: null, delivery);
            }
            else
            {
                pending.Accumulate(queued.Link, queued.Message.DeliveryId, maxSettleBatch);
            }
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The handler is foreign code. Its failures are logged and settled by the configured rule.")]
    private async Task RunConcurrentWorkerAsync()
    {
        var isPreSettled = _options.SettleMode == AmqpSettleMode.PreSettled;
        var isManual = _options.SettleMode == AmqpSettleMode.Manual;
        var delivery = new AmqpDelivery(isPreSettled);
        while (true)
        {
            await _arrivals!.TakeAsync(CancellationToken.None).ConfigureAwait(false);
            if (!TryTake(out var queued, out var isStopped))
            {
                if (isStopped)
                {
                    return;
                }

                // A lost link took its messages back after it announced them.
                continue;
            }

            var noPending = default(PendingAccepts);
            if (!TryPrepareDelivery(in queued, isPreSettled, isManual, ref delivery, ref noPending))
            {
                continue;
            }

            var activity = StartProcessActivity(delivery);
            try
            {
                await _handler(delivery, _handlerStop.Token).ConfigureAwait(false);
                CompleteConcurrentDelivery(delivery, isManual);
            }
            catch (Exception exception)
            {
                OnHandlerFailed(delivery, exception, activity);
            }
            finally
            {
                activity?.Dispose();
            }

            delivery.CloseContent();
            queued.Message.Block.Release();
        }
    }

    private void OnHandlerFailed(
        AmqpDelivery delivery,
        Exception exception,
        Activity? activity)
    {
        if (exception is OperationCanceledException
            && _handlerStop.IsCancellationRequested)
        {
            delivery.TrySettle(SettleAction.Release);
            return;
        }

        HareTracing.RecordError(activity, exception);
        _context.Metrics.HandlerFailed();
        AmqpLog.HandlerFailed(_context.Logger, _options.Queue, exception);
        delivery.TrySettle(
            _options.OnHandlerError == AmqpHandlerErrorAction.Discard
                ? SettleAction.Discard
                : SettleAction.Fail);
    }

    private void RememberOffset(in AmqpMessageView message)
    {
        if (!message.TryGetMessageAnnotation("x-stream-offset"u8, out var value)
            || !value.TryGetInt64(out var offset))
        {
            return;
        }

        var last = Volatile.Read(ref _lastOffset);
        while (offset > last)
        {
            var seen = Interlocked.CompareExchange(ref _lastOffset, offset, last);
            if (seen == last)
            {
                return;
            }

            last = seen;
        }
    }
}
