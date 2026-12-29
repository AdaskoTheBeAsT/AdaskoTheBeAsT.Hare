using System;
using System.Collections.Generic;
using System.Linq;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp.Publishing;

/// <summary>
/// Tracks unsettled sender deliveries by <see cref="DeliveryTag"/> across link reconnects and reconciles them against
/// the broker's <c>Attach.Unsettled</c> map per OASIS AMQP 1.0 Part 2 §2.6.13.
/// </summary>
/// <remarks>Every member is called while the publish pipeline's gate is held.</remarks>
internal sealed class SenderRecoveryState
{
    private const uint UnsettledStateDurability = 2;
    private const int EstimatedEntryBytes = 16;
    private const int AttachFixedOverhead = 256;

    private readonly bool _republishFallback;
    private readonly Dictionary<DeliveryTag, QueuedMessage> _unsettled = [];
    private readonly Dictionary<uint, DeliveryTag> _deliveryTags = [];
    private readonly Queue<PendingResumeAction> _resumeQueue = new();

    public SenderRecoveryState(bool republishFallback)
    {
        _republishFallback = republishFallback;
    }

    public bool HasPendingResume => _resumeQueue.Count > 0;

    public IReadOnlyDictionary<DeliveryTag, DeliveryState?>? BuildAttachUnsettled(
        int maxFrameSize,
        out bool incomplete)
    {
        if (_unsettled.Count == 0)
        {
            incomplete = false;
            return null;
        }

        var budget = Math.Max(1, (maxFrameSize - AttachFixedOverhead) / EstimatedEntryBytes);
        var map = new Dictionary<DeliveryTag, DeliveryState?>(Math.Min(_unsettled.Count, budget));
        foreach (var tag in _unsettled.Keys)
        {
            if (map.Count >= budget)
            {
                break;
            }

            map.Add(tag, value: null);
        }

        incomplete = _unsettled.Count > map.Count;
        return map;
    }

    public DeliveryTag TrackSent(
        uint deliveryId,
        in QueuedMessage queued)
    {
        var tag = DeliveryTag.FromUInt64(queued.Key);
        _unsettled[tag] = queued;
        _deliveryTags[deliveryId] = tag;
        return tag;
    }

    public void TrackResumed(
        uint deliveryId,
        DeliveryTag tag,
        in QueuedMessage queued)
    {
        _unsettled[tag] = queued;
        _deliveryTags[deliveryId] = tag;
    }

    public void OnSettled(uint deliveryId)
    {
        if (_deliveryTags.Remove(deliveryId, out var tag)
            && _unsettled.Remove(tag, out var owned))
        {
            owned.Release();
        }
    }

    public void OnDetached()
    {
        _deliveryTags.Clear();
        _resumeQueue.Clear();
    }

    public void Reconcile(
        AttachPerformative attach,
        PublishWindow window,
        HareMetrics metrics,
        HareException? lastDetachReason)
    {
        _deliveryTags.Clear();
        _resumeQueue.Clear();

        var remote = attach.Unsettled;
        var supportsRecovery = attach.TargetDurability >= UnsettledStateDurability || remote is not null;
        var settledRemoteTags = new HashSet<DeliveryTag>();

        foreach (var (tag, queued) in new List<KeyValuePair<DeliveryTag, QueuedMessage>>(_unsettled))
        {
            if (remote is not null
                && remote.TryGetValue(tag, out var remoteState))
            {
                ReconcileRemoteEntry(tag, in queued, remoteState, window, metrics, settledRemoteTags);
                continue;
            }

            ReconcileMissingEntry(
                tag,
                in queued,
                attach.IncompleteUnsettled,
                supportsRecovery,
                window,
                lastDetachReason);
        }

        if (remote is null)
        {
            return;
        }

        foreach (var remoteTag in remote.Keys.Where(tag =>
                     !_unsettled.ContainsKey(tag) && !settledRemoteTags.Contains(tag)))
        {
            EnqueueSettleOnly(remoteTag);
        }
    }

    public bool TryPeekResume(out PendingResumeAction action) => _resumeQueue.TryPeek(out action);

    public void DequeueResume() => _resumeQueue.Dequeue();

    public void DisposeAll()
    {
        foreach (var owned in _unsettled.Values)
        {
            owned.Release();
        }

        _unsettled.Clear();
        _deliveryTags.Clear();
        _resumeQueue.Clear();
    }

    private static OutboundMessage SliceFromOffset(
        in OutboundMessage message,
        ulong sectionOffset)
    {
        if (sectionOffset == 0)
        {
            return message;
        }

        if (sectionOffset >= (ulong)message.Length)
        {
            return OutboundMessage.FromEncoded(ReadOnlyMemory<byte>.Empty);
        }

        var skip = (int)sectionOffset;
        var totalLength = (int)message.Length;
        var remaining = new byte[totalLength - skip];
        Span<byte> prefix = stackalloc byte[OutboundMessage.MaximumPrefixLength];
        message.WritePrefix(prefix);
        prefix = prefix[..message.PrefixLength];
        var written = 0;
        if (skip < prefix.Length)
        {
            var part = prefix[skip..];
            part.CopyTo(remaining);
            written = part.Length;
            skip = 0;
        }
        else
        {
            skip -= prefix.Length;
        }

        if (written < remaining.Length)
        {
            message.Content.Span[skip..].CopyTo(remaining.AsSpan(written));
        }

        return OutboundMessage.FromEncoded(remaining);
    }

    private static AmqpPublishRejectedException CreateRejection(DeliveryState state)
    {
        var outcome = state.ToOutcome() ?? AmqpOutcome.Modified;
        var error = state.Error;
        var details = error is null ? "." : $": {error}";
        var message = outcome == AmqpOutcome.Released
            ? "The broker released the message, because no queue is bound for it."
            : $"The broker answered with the outcome {outcome}{details}";
        return new AmqpPublishRejectedException(message)
        {
            Outcome = outcome,
            Condition = error?.Condition,
        };
    }

    private static PublishOutcomeUnknownException CreateUnknownOutcome(Exception? reason) =>
        reason is null
            ? new PublishOutcomeUnknownException(
                "The broker did not report the unsettled delivery after link recovery.")
            : new PublishOutcomeUnknownException(
                $"The broker did not answer before the link was closed. {reason.Message}",
                reason);

    private void ReconcileRemoteEntry(
        DeliveryTag tag,
        in QueuedMessage queued,
        DeliveryState? remoteState,
        PublishWindow window,
        HareMetrics metrics,
        HashSet<DeliveryTag> settledRemoteTags)
    {
        if (remoteState is { IsTerminalOutcome: true })
        {
            _unsettled.Remove(tag);
            queued.Release();
            if (remoteState.Kind == DeliveryStateKind.Accepted)
            {
                if (window.Complete(queued.Key))
                {
                    metrics.Confirmed(1);
                }
            }
            else
            {
                window.Complete(queued.Key, CreateRejection(remoteState));
                metrics.Rejected();
            }

            settledRemoteTags.Add(tag);
            EnqueueSettleOnly(tag);
            return;
        }

        if (remoteState is { Kind: DeliveryStateKind.Received })
        {
            var payload = SliceFromOffset(queued.Message, remoteState.SectionOffset);
            _resumeQueue.Enqueue(new PendingResumeAction(ResumeActionKind.Resume, queued, tag, remoteState, payload));
            return;
        }

        _resumeQueue.Enqueue(
            new PendingResumeAction(ResumeActionKind.Resume, queued, tag, state: null, queued.Message));
    }

    private void ReconcileMissingEntry(
        DeliveryTag tag,
        in QueuedMessage queued,
        bool incompleteUnsettled,
        bool supportsRecovery,
        PublishWindow window,
        HareException? lastDetachReason)
    {
        var shouldResend = !incompleteUnsettled && supportsRecovery;
        if (shouldResend || _republishFallback)
        {
            _resumeQueue.Enqueue(
                new PendingResumeAction(ResumeActionKind.Resend, queued, tag, state: null, queued.Message));
            return;
        }

        _unsettled.Remove(tag);
        queued.Release();
        window.Complete(queued.Key, CreateUnknownOutcome(lastDetachReason));
    }

    private void EnqueueSettleOnly(DeliveryTag tag) =>
        _resumeQueue.Enqueue(
            new PendingResumeAction(
                ResumeActionKind.SettleOnly,
                message: default,
                tag,
                state: null,
                OutboundMessage.FromEncoded(ReadOnlyMemory<byte>.Empty)));
}
