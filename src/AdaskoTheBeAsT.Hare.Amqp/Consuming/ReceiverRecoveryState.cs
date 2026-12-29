using System;
using System.Collections.Generic;
using System.Linq;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>
/// Tracks unsettled inbound deliveries by <see cref="DeliveryTag"/> across link drops and reconciles them against the
/// broker's <c>Attach.Unsettled</c> map per OASIS AMQP 1.0 Part 2 §2.6.13.
/// </summary>
/// <remarks>Every member is called while the consumer's shared session gate is held.</remarks>
internal sealed class ReceiverRecoveryState
{
    private const int EstimatedEntryBytes = 24;
    private const int AttachFixedOverhead = 256;

    private readonly Dictionary<DeliveryTag, TrackedInboundDelivery> _unsettled = [];
    private readonly Dictionary<uint, DeliveryTag> _byDeliveryId = [];
    private readonly Dictionary<AmqpDelivery, DeliveryTag> _byActiveDelivery = [];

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
        foreach (var (tag, tracked) in _unsettled)
        {
            if (map.Count >= budget)
            {
                break;
            }

            map.Add(tag, tracked.LocalState);
        }

        incomplete = _unsettled.Count > map.Count;
        return map;
    }

    public void Reconcile(AttachPerformative attach)
    {
        _byDeliveryId.Clear();
        if (attach.IncompleteUnsettled)
        {
            return;
        }

        var remote = attach.Unsettled;
        foreach (var (tag, tracked) in new List<KeyValuePair<DeliveryTag, TrackedInboundDelivery>>(_unsettled))
        {
            if (remote is not null
                && remote.ContainsKey(tag))
            {
                continue;
            }

            RemoveTracked(tag, tracked);
        }
    }

    public void OnDeliveryStarted(
        ConsumerLink link,
        uint deliveryId,
        ReadOnlySpan<byte> deliveryTag)
    {
        if (deliveryTag.IsEmpty)
        {
            return;
        }

        var tag = DeliveryTag.FromSpan(deliveryTag);
        _byDeliveryId[deliveryId] = tag;
        if (!_unsettled.TryGetValue(tag, out var tracked))
        {
            tracked = new TrackedInboundDelivery(tag);
            _unsettled[tag] = tracked;
        }

        tracked.CurrentLink = link;
        tracked.CurrentDeliveryId = deliveryId;
    }

    public void OnPartialAborted(uint deliveryId)
    {
        if (_byDeliveryId.Remove(deliveryId, out var tag)
            && _unsettled.TryGetValue(tag, out var tracked))
        {
            RemoveTracked(tag, tracked);
        }
    }

    public void BindActiveDelivery(
        ConsumerLink link,
        uint deliveryId,
        AmqpDelivery delivery)
    {
        if (!_byDeliveryId.TryGetValue(deliveryId, out var tag)
            || !_unsettled.TryGetValue(tag, out var tracked))
        {
            return;
        }

        if (tracked.ActiveDelivery is { } previous)
        {
            _byActiveDelivery.Remove(previous);
        }

        tracked.ActiveDelivery = delivery;
        tracked.CurrentLink = link;
        tracked.CurrentDeliveryId = deliveryId;
        _byActiveDelivery[delivery] = tag;
    }

    public TrackedInboundDelivery? FindActive(AmqpDelivery delivery) =>
        _byActiveDelivery.TryGetValue(delivery, out var tag)
        && _unsettled.TryGetValue(tag, out var tracked)
            ? tracked
            : null;

    public bool TryHandleResumed(
        ConsumerLink link,
        TransferPerformative transfer,
        uint deliveryId,
        ReadOnlySpan<byte> deliveryTag,
        out ReceiveBlock? restoredBlock,
        out int restoredLength)
    {
        restoredBlock = null;
        restoredLength = 0;
        if (deliveryTag.IsEmpty)
        {
            return false;
        }

        var tag = DeliveryTag.FromSpan(deliveryTag);
        if (!_unsettled.TryGetValue(tag, out var tracked))
        {
            if (transfer.IsSettled)
            {
                link.CompleteRecoveredDelivery();
                return true;
            }

            return false;
        }

        if (transfer.IsSettled)
        {
            RemoveTracked(tag, tracked);
            link.CompleteRecoveredDelivery();
            return true;
        }

        if (tracked.LocalState is { IsTerminalOutcome: true }
            && tracked.PendingAction is { } action)
        {
            link.SendRecoveredDisposition(deliveryId, action, tracked.PendingAnnotations);
            RemoveTracked(tag, tracked);
            link.CompleteRecoveredDelivery();
            return true;
        }

        tracked.CurrentLink = link;
        tracked.CurrentDeliveryId = deliveryId;
        _byDeliveryId[deliveryId] = tag;

        if (tracked.ActiveDelivery is { } active)
        {
            active.Rebind(link, deliveryId);
            link.TrackRecoveredDeliveryId(deliveryId);
            return true;
        }

        if (tracked.PartialAssembly is { } partial)
        {
            restoredBlock = partial;
            restoredLength = tracked.PartialLength;
            tracked.PartialAssembly = null;
            tracked.PartialLength = 0;
            tracked.LocalState = null;
            return false;
        }

        return false;
    }

    public void OnSettledOnOpenLink(uint deliveryId)
    {
        if (_byDeliveryId.Remove(deliveryId, out var tag)
            && _unsettled.TryGetValue(tag, out var tracked))
        {
            RemoveTracked(tag, tracked);
        }
    }

    public void RecordOfflineSettlement(
        AmqpDelivery? delivery,
        SettleAction action,
        AmqpMap? annotations)
    {
        if (delivery is null
            || !_byActiveDelivery.Remove(delivery, out var tag)
            || !_unsettled.TryGetValue(tag, out var tracked))
        {
            return;
        }

        tracked.ActiveDelivery = null;
        tracked.CurrentLink = null;
        tracked.PendingAction = action;
        tracked.PendingAnnotations = annotations;
        tracked.LocalState = DeliveryState.FromSettleAction(action, annotations);
    }

    public void SavePartialOnClose(
        ConsumerLink closingLink,
        uint deliveryId,
        ReceiveBlock? partialBlock,
        int assembledLength)
    {
        if (partialBlock is not null)
        {
            if (_byDeliveryId.TryGetValue(deliveryId, out var tag)
                && _unsettled.TryGetValue(tag, out var tracked))
            {
                tracked.ReleasePartial();
                tracked.PartialAssembly = partialBlock;
                tracked.PartialLength = assembledLength;
                tracked.LocalState = DeliveryState.Received(sectionNumber: 0, (ulong)assembledLength);
            }
            else
            {
                partialBlock.Release();
            }
        }

        foreach (var tracked in _unsettled.Values.Where(t => ReferenceEquals(t.CurrentLink, closingLink)))
        {
            tracked.CurrentLink = null;
        }

        _byDeliveryId.Clear();
    }

    public void ReleaseAll()
    {
        foreach (var tracked in _unsettled.Values)
        {
            tracked.ReleasePartial();
            tracked.CurrentLink = null;
        }

        _unsettled.Clear();
        _byDeliveryId.Clear();
        _byActiveDelivery.Clear();
    }

    private void RemoveTracked(
        DeliveryTag tag,
        TrackedInboundDelivery tracked)
    {
        if (tracked.ActiveDelivery is { } active)
        {
            _byActiveDelivery.Remove(active);
            tracked.ActiveDelivery = null;
        }

        tracked.CurrentLink = null;
        tracked.ReleasePartial();
        _unsettled.Remove(tag);
    }
}
