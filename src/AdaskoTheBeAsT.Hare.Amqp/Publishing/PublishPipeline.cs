using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp.Publishing;

/// <summary>
/// The messages of one publisher that have no answer yet. Messages wait here for a connection, for credit and for the
/// session window, and are written in the order of the calls. It outlives the links it sends on.
/// </summary>
/// <remarks>The gate of <see cref="Window"/> is also the gate of the session, so one lock guards everything.</remarks>
internal sealed class PublishPipeline
{
    private const int KeyBatchSize = 64;

    private readonly bool _republish;
    private readonly SenderRecoveryState? _recovery;
    private readonly HareMetrics _metrics;
    private readonly Queue<QueuedMessage> _waiting = new();

    // The messages without an answer, indexed by delivery-id. The window never holds more than this many.
    private readonly QueuedMessage[] _sent;
    private readonly uint _mask;
    private uint _sentStart;
    private uint _sentEnd;
    private PublisherLink? _link;
    private HareException? _lastDetachReason;
    private ulong _lastKey;
    private long _offset;
    private bool _isSuspended;

    public PublishPipeline(
        AmqpPublisherOptions options,
        HareMetrics metrics)
    {
        _republish = options.RepublishUnconfirmed;
        _recovery = options.LinkRecovery ? new SenderRecoveryState(options.RepublishUnconfirmed) : null;
        _metrics = metrics;
        Window = new PublishWindow(options.MaxUnconfirmed);
        var size = BitOperations.RoundUpToPowerOf2((uint)options.MaxUnconfirmed);
        _sent = new QueuedMessage[size];
        _mask = size - 1;
    }

    public PublishWindow Window { get; }

    /// <summary>Gets a value indicating whether <see cref="WaitForCapacityAsync"/> would not wait now.</summary>
    public bool HasCapacity => Volatile.Read(ref _link) is not { } link || link.Session.Frames.HasCapacity;

    /// <summary>Waits while the connection has too much unsent output.</summary>
    public ValueTask WaitForCapacityAsync(CancellationToken cancellationToken) =>
        Volatile.Read(ref _link) is { } link
            ? link.Session.Frames.WaitForCapacityAsync(cancellationToken)
            : ValueTask.CompletedTask;

    /// <summary>Snapshots unsettled deliveries for an AMQP 1.0 link-recovery <c>Attach</c> frame.</summary>
    public IReadOnlyDictionary<DeliveryTag, DeliveryState?>? BuildAttachUnsettled(
        int maxFrameSize,
        out bool incomplete)
    {
        if (_recovery is null)
        {
            incomplete = false;
            return null;
        }

        lock (Window.Gate)
        {
            return _recovery.BuildAttachUnsettled(maxFrameSize, out incomplete);
        }
    }

    /// <summary>Sends a message or puts it in the queue. The caller took a place in <see cref="Window"/>.</summary>
    /// <param name="message">The message.</param>
    /// <param name="publish">Gets the answer.</param>
    /// <param name="keepsContent">Whether the content stays unchanged until <paramref name="publish"/> is done.</param>
    /// <returns>Whether nobody attaches links any more, so the caller must start that again.</returns>
    public bool Publish(
        in OutboundMessage message,
        PendingPublish publish,
        bool keepsContent)
    {
        FrameConnection? frames;
        OutboundFlush flush;
        bool wasSuspended;
        lock (Window.Gate)
        {
            var key = ++_lastKey;
            Window.Add(key, publish);
            _metrics.Published();
            frames = _link?.Session.Frames;
            wasSuspended = PublishOneLocked(key, in message, keepsContent, out flush);
        }

        if (flush.IsPending)
        {
            frames?.FlushOutput(flush);
        }

        return wasSuspended;
    }

    /// <summary>Sends a message inside an active AMQP 1.0 transaction on the current connection.</summary>
    public void PublishTransactional(
        in OutboundMessage message,
        PendingPublish publish,
        bool keepsContent,
        AmqpTransaction transaction)
    {
        FrameConnection? frames;
        OutboundFlush flush;
        lock (Window.Gate)
        {
            if (_link is not { IsOpen: true } link)
            {
                Window.Leave(1);
                throw transaction.Engine.Frames.IsOpen
                    ? new ConnectionClosedException("The publisher link is not attached.")
                    : transaction.Engine.Frames.CreateClosedException();
            }

            if (!ReferenceEquals(link.Session.Engine, transaction.Engine))
            {
                Window.Leave(1);
                throw new InvalidOperationException(
                    "The publisher is attached to a different AMQP connection than the transaction.");
            }

            var key = ++_lastKey;
            Window.Add(key, publish);
            _metrics.Published();
            frames = link.Session.Frames;
            var queued = new QueuedMessage(key, message, transaction.IdBytes);
            flush = default;
            if (_waiting.Count != 0
                || (_recovery?.HasPendingResume ?? false)
                || !TrySendCore(queued, deferFlush: true, out flush))
            {
                _waiting.Enqueue(keepsContent ? queued : queued.Copy());
            }
        }

        if (flush.IsPending)
        {
            frames?.FlushOutput(flush);
        }
    }

    /// <summary>
    /// Sends a batch segment or puts its messages in the queue under one gate acquisition. The caller took
    /// <see cref="IOutboundMessageBatch.Count"/> places in <see cref="Window"/>.
    /// </summary>
    public bool PublishBatch<TBatch>(
        scoped TBatch batch,
        PendingPublish publish,
        bool keepsContent)
        where TBatch : IOutboundMessageBatch, allows ref struct
    {
        var count = batch.Count;
        var wasSuspended = false;
        var flush = default(OutboundFlush);
        FrameConnection? frames = null;
        try
        {
            lock (Window.Gate)
            {
                var firstKey = AddBatchToWindowLocked(count, publish);
                var index = 0;
                while (index < count)
                {
                    if (_recovery is null
                        && _waiting.Count == 0
                        && _link is { } link
                        && TrySendFastPrefixLocked(
                            link,
                            batch,
                            index,
                            count - index,
                            firstKey + (ulong)index,
                            keepsContent,
                            out var sentFast,
                            out var segmentFlush))
                    {
                        frames = link.Session.Frames;
                        flush = flush.Combine(segmentFlush);
                        index += sentFast;
                        continue;
                    }

                    var message = batch.Get(index);
                    frames ??= _link?.Session.Frames;
                    wasSuspended |= PublishOneLocked(
                        firstKey + (ulong)index,
                        in message,
                        keepsContent,
                        out var itemFlush);
                    flush = flush.Combine(itemFlush);
                    index++;
                }
            }
        }
        finally
        {
            if (flush.IsPending)
            {
                frames?.FlushOutput(flush);
            }
        }

        _metrics.Published(count);
        return wasSuspended;
    }

    /// <summary>Sends on this link from now on and reconciles unsettled deliveries when recovery is enabled.</summary>
    [SuppressMessage(
        "Concurrency",
        "ParallelChecker:Data race",
        Justification = "The session calls it while it holds the gate.")]
    public void Attach(
        PublisherLink link,
        AttachPerformative attach)
    {
        Volatile.Write(ref _link, link);
        _sentStart = link.NextDeliveryId;
        _sentEnd = _sentStart;
        _offset = 0;
        _recovery?.Reconcile(attach, Window, _metrics, _lastDetachReason);
        _lastDetachReason = null;
    }

    /// <summary>
    /// Ends the use of a link. The outcome of the messages without an answer is unknown unless link recovery retains
    /// them. The caller holds the gate.
    /// </summary>
    [SuppressMessage(
        "Concurrency",
        "ParallelChecker:Data race",
        Justification = "The session calls it while it holds the gate.")]
    public void Detach(
        PublisherLink link,
        HareException reason)
    {
        if (!ReferenceEquals(_link, link))
        {
            return;
        }

        Volatile.Write(ref _link, value: null);
        _lastDetachReason = reason;
        _offset = 0;
        var notStarted = _waiting.ToArray();
        _waiting.Clear();
        _recovery?.OnDetached();

        for (; _sentStart != _sentEnd; _sentStart = unchecked(_sentStart + 1))
        {
            ref var sent = ref _sent[_sentStart & _mask];
            if (sent.Key == 0)
            {
                continue;
            }

            if (_recovery is not null
                && !sent.IsTransactional)
            {
                // Owned by _recovery._unsettled; reconciled on next Attach.
            }
            else if (_republish && !sent.IsTransactional)
            {
                _waiting.Enqueue(sent.AsSent());
            }
            else
            {
                sent.Release();
                Window.Complete(sent.Key, CreateUnknownOutcome(reason));
            }

            sent = default;
        }

        foreach (var queued in notStarted)
        {
            if (queued.IsTransactional)
            {
                queued.Release();
                Window.Complete(queued.Key, reason);
            }
            else
            {
                _waiting.Enqueue(queued);
            }
        }
    }

    /// <summary>Sends pending recovery actions and waiting messages as far as credit and window allow.</summary>
    public void SendWaiting()
    {
        if (_recovery is not null
            && !DrainResumeQueue())
        {
            return;
        }

        while (_waiting.TryPeek(out var queued)
               && TrySend(queued))
        {
            _waiting.Dequeue();
        }
    }

    /// <summary>Handles the answer of the broker for a range of messages. The caller holds the gate.</summary>
    public void OnOutcome(DispositionPerformative disposition)
    {
        // The range comes from the network, so it is cut to what was really sent.
        var first = SerialNumber.Distance(disposition.First, _sentStart) < 0 ? _sentStart : disposition.First;
        var end = unchecked(disposition.Last + 1);
        end = SerialNumber.Distance(end, _sentEnd) > 0 ? _sentEnd : end;
        if (disposition.Outcome is null
            && !disposition.IsSettled)
        {
            return;
        }

        Span<ulong> keys = stackalloc ulong[KeyBatchSize];
        var count = 0;
        for (var id = first; SerialNumber.Distance(end, id) > 0; id = unchecked(id + 1))
        {
            ref var sent = ref _sent[id & _mask];
            if (sent.Key == 0)
            {
                continue;
            }

            var key = sent.Key;
            sent.Release();
            sent = default;
            _recovery?.OnSettled(id);
            if (disposition.Outcome != AmqpOutcome.Accepted)
            {
                Reject(key, disposition);
                continue;
            }

            keys[count++] = key;
            if (count == keys.Length)
            {
                Accept(keys);
                count = 0;
            }
        }

        Accept(keys[..count]);
        while (_sentStart != _sentEnd
               && _sent[_sentStart & _mask].Key == 0)
        {
            _sentStart = unchecked(_sentStart + 1);
        }
    }

    /// <summary>Fails the waiting messages because no link can be attached. A later message starts over.</summary>
    public void Suspend(Exception reason)
    {
        lock (Window.Gate)
        {
            _isSuspended = true;
            FailWaiting(reason);
        }
    }

    /// <summary>Fails everything that has no answer yet, and all later calls.</summary>
    public void Close()
    {
        var reason = new ConnectionClosedException("The publisher was closed.")
        {
            IsClientInitiated = true,
        };
        lock (Window.Gate)
        {
            FailWaiting(reason);
            for (; _sentStart != _sentEnd; _sentStart = unchecked(_sentStart + 1))
            {
                ref var sent = ref _sent[_sentStart & _mask];
                sent.Release();
                sent = default;
            }

            _recovery?.DisposeAll();
            Window.Fail(CreateUnknownOutcome(reason), reason);
        }
    }

    private static PublishOutcomeUnknownException CreateUnknownOutcome(Exception reason) =>
        new($"The broker did not answer before the link was closed. {reason.Message}", reason);

    private static AmqpPublishRejectedException CreateRejection(DispositionPerformative disposition)
    {
        var outcome = disposition.Outcome ?? AmqpOutcome.Modified;
        var error = disposition.Error;
        var details = error is null ? "." : $": {error}";
        var message = outcome == AmqpOutcome.Released
            ? "The broker released the message, because no queue is bound for it."
            : $"The broker answered with the outcome {outcome}{details}";
        return new AmqpPublishRejectedException(message)
        {
            Outcome = outcome,
            Condition = error?.Condition,
            Queue = GetDetail(error, "queue"),
            Reason = GetDetail(error, "reason"),
        };
    }

    private static string? GetDetail(
        AmqpErrorInfo? error,
        string key) =>
        error?.Details is { } details && details.TryGetValue(key, out var value) && value.TryGetString(out var text)
            ? text
            : null;

    private bool DrainResumeQueue()
    {
        if (_link is not { } link)
        {
            return false;
        }

        while (_recovery!.TryPeekResume(out var action))
        {
            if (!TrySendResumeAction(link, in action))
            {
                return false;
            }

            _recovery.DequeueResume();
        }

        return true;
    }

    private bool TrySendResumeAction(
        PublisherLink link,
        in PendingResumeAction action)
    {
        var isSettleOnly = action.Kind == ResumeActionKind.SettleOnly;
        var isResumed = action.Kind != ResumeActionKind.Resend;
        var sent = link.TrySendCustom(
            action.ResumePayload,
            ref _offset,
            action.Tag.Memory,
            transactionId: default,
            isResumed,
            action.State,
            settledOverride: isSettleOnly ? true : null,
            deferFlush: false,
            out _);
        if (!sent)
        {
            return false;
        }

        _offset = 0;
        if (!isSettleOnly)
        {
            _sentEnd = link.NextDeliveryId;
            var deliveryId = unchecked(_sentEnd - 1);
            _sent[deliveryId & _mask] = new QueuedMessage(action.Message.Key, message: default);
            _recovery!.TrackResumed(deliveryId, action.Tag, action.Message);
        }

        return true;
    }

    private void Accept(ReadOnlySpan<ulong> keys)
    {
        if (!keys.IsEmpty)
        {
            _metrics.Confirmed(Window.CompleteAll(keys));
        }
    }

    private void Reject(
        ulong key,
        DispositionPerformative disposition)
    {
        if (disposition.Outcome is null)
        {
            Window.Complete(
                key,
                new PublishOutcomeUnknownException("The broker settled the message without an outcome."));
            return;
        }

        Window.Complete(key, CreateRejection(disposition));
        _metrics.Rejected();
    }

    private ulong AddBatchToWindowLocked(
        int count,
        PendingPublish publish)
    {
        var firstKey = _lastKey + 1;
        var added = 0;
        try
        {
            for (var i = 0; i < count; i++)
            {
                Window.Add(firstKey + (ulong)i, publish);
                added++;
            }
        }
        catch
        {
            if (added > 0)
            {
                Window.Rollback(added);
            }

            Window.Leave(count - added);
            throw;
        }

        _lastKey = firstKey + (ulong)count - 1;
        return firstKey;
    }

    private bool PublishOneLocked(
        ulong key,
        in OutboundMessage message,
        bool keepsContent,
        out OutboundFlush flush)
    {
        var queued = new QueuedMessage(key, message);
        var retainCopy = _republish || _recovery is not null;
        if (retainCopy && !keepsContent)
        {
            queued = queued.Copy();
            keepsContent = true;
        }

        flush = default;
        if (_waiting.Count == 0
            && _recovery?.HasPendingResume != true
            && TrySendCore(queued, deferFlush: true, out flush))
        {
            return false;
        }

        _waiting.Enqueue(keepsContent ? queued : queued.Copy());
        var wasSuspended = _isSuspended;
        _isSuspended = false;
        return wasSuspended;
    }

#pragma warning disable S107 // Zero-allocation batch publish hot path passes ref-struct batch and outputs inline.
    private bool TrySendFastPrefixLocked<TBatch>(
        PublisherLink link,
        scoped TBatch batch,
        int start,
        int count,
        ulong firstKey,
        bool keepsContent,
        out int sentCount,
        out OutboundFlush flush)
#pragma warning restore S107
        where TBatch : IOutboundMessageBatch, allows ref struct
    {
        sentCount = link.TryEnqueueBatch(batch, start, count, out var firstDeliveryId, out flush);
        if (sentCount == 0)
        {
            return false;
        }

        _sentEnd = link.NextDeliveryId;
        for (var i = 0; i < sentCount; i++)
        {
            var deliveryId = unchecked(firstDeliveryId + (uint)i);
            var key = firstKey + (ulong)i;
            if (_republish)
            {
                var queued = new QueuedMessage(key, batch.Get(start + i));
                _sent[deliveryId & _mask] = keepsContent ? queued : queued.Copy();
            }
            else
            {
                _sent[deliveryId & _mask] = new QueuedMessage(key, message: default);
            }
        }

        return true;
    }

    /// <summary>Sends a message, or as much of it as possible. Returns whether it needs no more attention.</summary>
    private bool TrySend(in QueuedMessage queued) => TrySendCore(queued, deferFlush: false, out _);

    private bool TrySendCore(
        in QueuedMessage queued,
        bool deferFlush,
        out OutboundFlush flush)
    {
        flush = default;
        if (_link is not { } link)
        {
            return false;
        }

        if (link.MaxMessageSize > 0
            && (ulong)queued.Message.Length > link.MaxMessageSize)
        {
            queued.Release();
            Window.Complete(
                queued.Key,
                new ArgumentException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"The message has {queued.Message.Length} bytes. The broker accepts at most {link.MaxMessageSize}.")));
            return true;
        }

        var useRecoveryTag = _recovery is not null && !queued.IsTransactional;
        if (!SendTransfer(link, in queued, useRecoveryTag, deferFlush, out flush))
        {
            return false;
        }

        _offset = 0;
        _sentEnd = link.NextDeliveryId;
        var deliveryId = unchecked(_sentEnd - 1);
        ref var entry = ref _sent[deliveryId & _mask];
        if (useRecoveryTag)
        {
            _recovery!.TrackSent(deliveryId, in queued);
            entry = new QueuedMessage(queued.Key, message: default);
        }
        else if (_republish && !queued.IsTransactional)
        {
            entry = queued;
        }
        else
        {
            queued.Release();
            entry = new QueuedMessage(queued.Key, message: default, queued.IsTransactional ? [] : null);
        }

        return true;
    }

    private bool SendTransfer(
        PublisherLink link,
        in QueuedMessage queued,
        bool useRecoveryTag,
        bool deferFlush,
        out OutboundFlush flush)
    {
        if (queued.IsTransactional || useRecoveryTag)
        {
            var deliveryTag = useRecoveryTag ? DeliveryTag.FromUInt64(queued.Key).Memory : default;
            return link.TrySendCustom(
                queued.Message,
                ref _offset,
                deliveryTag,
                queued.TransactionId,
                isResumed: false,
                state: null,
                settledOverride: null,
                deferFlush,
                out flush);
        }

        if (deferFlush)
        {
            return link.TryEnqueue(queued.Message, ref _offset, out flush);
        }

        flush = default;
        return link.TrySend(queued.Message, ref _offset);
    }

    private void FailWaiting(Exception reason)
    {
        while (_waiting.TryDequeue(out var queued))
        {
            queued.Release();
            Window.Complete(queued.Key, queued.WasSent ? CreateUnknownOutcome(reason) : reason);
        }
    }
}
