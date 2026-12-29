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
    private readonly HareMetrics _metrics;
    private readonly Queue<QueuedMessage> _waiting = new();

    // The messages without an answer, indexed by delivery-id. The window never holds more than this many.
    private readonly QueuedMessage[] _sent;
    private readonly uint _mask;
    private uint _sentStart;
    private uint _sentEnd;
    private PublisherLink? _link;
    private ulong _lastKey;
    private long _offset;
    private bool _isSuspended;

    public PublishPipeline(
        AmqpPublisherOptions options,
        HareMetrics metrics)
    {
        _republish = options.RepublishUnconfirmed;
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
                    if (_waiting.Count == 0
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

    /// <summary>Sends on this link from now on. The caller holds the gate.</summary>
    [SuppressMessage(
        "Concurrency",
        "ParallelChecker:Data race",
        Justification = "The session calls it while it holds the gate.")]
    public void Attach(PublisherLink link)
    {
        Volatile.Write(ref _link, link);
        _sentStart = link.NextDeliveryId;
        _sentEnd = _sentStart;
        _offset = 0;
    }

    /// <summary>
    /// Ends the use of a link. The outcome of the messages without an answer is unknown. The caller holds the gate.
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
        _offset = 0;
        var notStarted = _republish ? _waiting.ToArray() : [];
        if (_republish)
        {
            _waiting.Clear();
        }

        for (; _sentStart != _sentEnd; _sentStart = unchecked(_sentStart + 1))
        {
            ref var sent = ref _sent[_sentStart & _mask];
            if (sent.Key == 0)
            {
                continue;
            }

            if (_republish)
            {
                _waiting.Enqueue(sent.AsSent());
            }
            else
            {
                Window.Complete(sent.Key, CreateUnknownOutcome(reason));
            }

            sent = default;
        }

        foreach (var queued in notStarted)
        {
            _waiting.Enqueue(queued);
        }
    }

    /// <summary>Sends the waiting messages as far as credit and window allow. The caller holds the gate.</summary>
    public void SendWaiting()
    {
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
        if (_republish && !keepsContent)
        {
            queued = queued.Copy();
            keepsContent = true;
        }

        flush = default;
        if (_waiting.Count == 0
            && TrySendCore(queued, deferFlush: true, out flush))
        {
            return false;
        }

        _waiting.Enqueue(keepsContent ? queued : queued.Copy());
        var wasSuspended = _isSuspended;
        _isSuspended = false;
        return wasSuspended;
    }

    private bool TrySendFastPrefixLocked<TBatch>(
        PublisherLink link,
        scoped TBatch batch,
        int start,
        int count,
        ulong firstKey,
        bool keepsContent,
        out int sentCount,
        out OutboundFlush flush)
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

        var sent = deferFlush
            ? link.TryEnqueue(queued.Message, ref _offset, out flush)
            : link.TrySend(queued.Message, ref _offset);
        if (!sent)
        {
            return false;
        }

        _offset = 0;
        _sentEnd = link.NextDeliveryId;
        ref var entry = ref _sent[unchecked(_sentEnd - 1) & _mask];
        if (_republish)
        {
            entry = queued;
        }
        else
        {
            queued.Release();
            entry = new QueuedMessage(queued.Key, message: default);
        }

        return true;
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
