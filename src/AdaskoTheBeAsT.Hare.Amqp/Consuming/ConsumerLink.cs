using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>The link of a consumer on one connection.</summary>
internal sealed class ConsumerLink
    : ReceiverLink,
        ISupervisedConnection
{
    private readonly ConsumerDispatcher _dispatcher;
    private readonly ActiveStateNotifier? _activeState;
    private readonly ReceiverRecoveryState? _recovery;

    // Guarded by the gate of the session.
    private readonly HashSet<uint> _unsettled = [];
    private readonly HashSet<uint> _timedOut = [];
    private HashSet<uint>? _transactional;
    private volatile bool _hasTimedOut;

    public ConsumerLink(
        LinkDefinition definition,
        int credit,
        ConsumerDispatcher dispatcher,
        ActiveStateNotifier? activeState,
        ReceiverRecoveryState? recovery = null)
        : base(definition, credit)
    {
        _dispatcher = dispatcher;
        _activeState = activeState;
        _recovery = recovery;
    }

    public bool HasRecovery => _recovery is not null;

    protected override bool TracksDeliveryTags => _recovery is not null;

    public override void OnFlow(FlowPerformative flow)
    {
        base.OnFlow(flow);
        if (_activeState is not null
            && flow.Properties is { } properties
            && properties.TryGetValue("rabbitmq:active", out var active)
            && active.Kind == AmqpValueKind.Boolean)
        {
            _activeState.Set(active.AsBoolean());
        }
    }

    public override void OnRemoteSettlement(DispositionPerformative disposition)
    {
        if (_transactional is { Count: > 0 })
        {
            HandleTransactionalRemoteSettlement(disposition);
            return;
        }

        // The client does not settle them here. RabbitMQ sends nothing more to a consumer that did not settle a message
        // in time, and an early answer would bring the messages back to a consumer that is stuck.
        _timedOut.UnionWith(
            _unsettled.Where(deliveryId =>
                SerialNumber.Distance(deliveryId, disposition.First) >= 0
                && SerialNumber.Distance(disposition.Last, deliveryId) >= 0));
        _hasTimedOut = _timedOut.Count > 0;
    }

    /// <summary>Returns whether the broker took back a message that is not settled yet.</summary>
    public bool IsTimedOut(uint deliveryId)
    {
        if (!_hasTimedOut)
        {
            return false;
        }

        lock (Session.Gate)
        {
            return _timedOut.Contains(deliveryId);
        }
    }

    /// <summary>Associates an active <see cref="AmqpDelivery"/> with its delivery-tag for link recovery.</summary>
    public void BindActiveDelivery(
        uint deliveryId,
        AmqpDelivery delivery)
    {
        if (_recovery is null)
        {
            return;
        }

        lock (Session.Gate)
        {
            _recovery.BindActiveDelivery(this, deliveryId, delivery);
        }
    }

    /// <summary>
    /// Tells the broker what happened to a message and makes place for a new one. When link recovery is enabled and
    /// the link is closed, records the outcome for reconciliation on re-attach.
    /// </summary>
    public void Settle(
        uint deliveryId,
        SettleAction action,
        AmqpMap? annotations = null,
        AmqpDelivery? delivery = null)
    {
        lock (Session.Gate)
        {
            if (_recovery is not null
                && delivery is not null
                && !Definition.IsPreSettled)
            {
                SettleRecoveredLocked(delivery, action, annotations);
                return;
            }

            if (IsOpen && (Definition.IsPreSettled || TrySend(deliveryId, deliveryId, action, annotations)))
            {
                Forget(deliveryId);
                _recovery?.OnSettledOnOpenLink(deliveryId);
                CompleteOne();
            }
        }
    }

    /// <summary>
    /// Tells the broker what happened to a contiguous range of messages and makes place for new ones. It does nothing
    /// when the link is closed.
    /// </summary>
    public void SettleRange(
        uint first,
        uint last,
        int count,
        SettleAction action)
    {
        lock (Session.Gate)
        {
            if (!IsOpen)
            {
                return;
            }

            if (!Definition.IsPreSettled)
            {
                if (!TrySend(first, last, action, annotations: null))
                {
                    return;
                }

                for (var i = 0; i < count; i++)
                {
                    var id = unchecked(first + (uint)i);
                    Forget(id);
                    _recovery?.OnSettledOnOpenLink(id);
                }
            }

            CompleteMany(count);
        }
    }

    public void RetireInTransaction(
        uint deliveryId,
        SettleAction action,
        AmqpMap? annotations,
        AmqpTransaction transaction)
    {
        lock (Session.Gate)
        {
            if (!IsOpen)
            {
                throw Session.Frames.CreateClosedException();
            }

            if (!ReferenceEquals(Session.Engine, transaction.Engine))
            {
                throw new InvalidOperationException(
                    "The delivery belongs to a different AMQP connection than the transaction.");
            }

            Session.Frames.Write(
                new TransactionalDispositionFrame(
                    Session.Channel,
                    deliveryId,
                    action,
                    annotations,
                    transaction.Id,
                    Session.MaxFrameSize));
            (_transactional ??= []).Add(deliveryId);
        }
    }

    public void CompleteTransactionalSettlement(
        uint deliveryId,
        SettleAction action,
        AmqpMap? annotations)
    {
        lock (Session.Gate)
        {
            if (_transactional is null
                || !_transactional.Remove(deliveryId))
            {
                return;
            }

            if (IsOpen && !Definition.IsPreSettled)
            {
                TrySend(deliveryId, deliveryId, action, annotations);
            }

            Forget(deliveryId);
            _recovery?.OnSettledOnOpenLink(deliveryId);
            if (IsOpen)
            {
                CompleteOne();
            }
        }
    }

    public void RevertTransactionalSettlement(uint deliveryId)
    {
        lock (Session.Gate)
        {
            _transactional?.Remove(deliveryId);
        }
    }

    /// <summary>Asks the broker for no more messages.</summary>
    public void StopReceiving()
    {
        lock (Session.Gate)
        {
            Stop();
        }
    }

    public async ValueTask DisposeAsync() => await Session.CloseAsync().ConfigureAwait(false);

    internal void SendRecoveredDisposition(
        uint deliveryId,
        SettleAction action,
        AmqpMap? annotations)
    {
        if (IsOpen && !Definition.IsPreSettled)
        {
            TrySend(deliveryId, deliveryId, action, annotations);
        }
    }

    internal void TrackRecoveredDeliveryId(uint deliveryId)
    {
        if (!Definition.IsPreSettled)
        {
            _unsettled.Add(deliveryId);
        }
    }

    internal void CompleteRecoveredDelivery() => CompleteOne();

    protected override HareException? OnAttached(AttachPerformative attach)
    {
        // Going on without a filter would deliver the wrong messages.
        var ignored = FilterSupport.FindIgnored(Definition.Filter, attach.Filter, Session.BrokerVersion);
        if (ignored.Length > 0)
        {
            return new BrokerException(
                $"The broker does not support or accept these filters: {string.Join(", ", ignored)}.")
            {
                Condition = ErrorCondition.NotImplemented,
            };
        }

        _recovery?.Reconcile(attach);
        return base.OnAttached(attach);
    }

    protected override bool OnResumedTransfer(
        TransferPerformative transfer,
        uint deliveryId,
        ReadOnlySpan<byte> deliveryTag,
        ReceivedFrame frame,
        int payloadStart)
    {
        if (_recovery is null)
        {
            return false;
        }

        if (_recovery.TryHandleResumed(
                this,
                transfer,
                deliveryId,
                deliveryTag,
                out var restoredBlock,
                out var restoredLength))
        {
            return true;
        }

        if (restoredBlock is not null)
        {
            RestoreAssembly(restoredBlock, restoredLength);
        }

        return false;
    }

    protected override void OnDeliveryStarted(
        uint deliveryId,
        ReadOnlySpan<byte> deliveryTag) =>
        _recovery?.OnDeliveryStarted(this, deliveryId, deliveryTag);

    protected override void OnPartialAborted(uint deliveryId) => _recovery?.OnPartialAborted(deliveryId);

    protected override void OnMessage(in ReceivedMessage message)
    {
        if (!Definition.IsPreSettled)
        {
            _unsettled.Add(message.DeliveryId);
        }

        if (_dispatcher.TryAdd(new QueuedDelivery(this, message)))
        {
            return;
        }

        message.Block.Release();
        Settle(message.DeliveryId, SettleAction.Release);
    }

    protected override void OnClosed(HareException reason)
    {
        if (_recovery is not null)
        {
            var partial = DetachAssembly(out var deliveryId, out var assembledLength);
            _recovery.SavePartialOnClose(this, deliveryId, partial, assembledLength);
        }

        base.OnClosed(reason);
        _dispatcher.Drop(this);
        _activeState?.Set(isActive: false);
    }

    private void HandleTransactionalRemoteSettlement(DispositionPerformative disposition)
    {
        var completed = 0;
        var timedOutAdded = false;
        foreach (var deliveryId in _unsettled.ToArray())
        {
            if (SerialNumber.Distance(deliveryId, disposition.First) < 0
                || SerialNumber.Distance(disposition.Last, deliveryId) < 0)
            {
                continue;
            }

            if (_transactional!.Contains(deliveryId))
            {
                if (disposition.IsSettled)
                {
                    _transactional.Remove(deliveryId);
                    Forget(deliveryId);
                    _recovery?.OnSettledOnOpenLink(deliveryId);
                    completed++;
                }

                continue;
            }

            _timedOut.Add(deliveryId);
            timedOutAdded = true;
        }

        if (timedOutAdded)
        {
            _hasTimedOut = _timedOut.Count > 0;
        }

        if (completed > 0)
        {
            CompleteMany(completed);
        }
    }

    private void SettleRecoveredLocked(
        AmqpDelivery delivery,
        SettleAction action,
        AmqpMap? annotations)
    {
        if (_recovery!.FindActive(delivery) is { CurrentLink: { IsOpen: true } targetLink } tracked
            && targetLink.TrySend(tracked.CurrentDeliveryId, tracked.CurrentDeliveryId, action, annotations))
        {
            var deliveryId = tracked.CurrentDeliveryId;
            targetLink.Forget(deliveryId);
            _recovery.OnSettledOnOpenLink(deliveryId);
            targetLink.CompleteOne();
            return;
        }

        _recovery.RecordOfflineSettlement(delivery, action, annotations);
    }

    private void Forget(uint deliveryId)
    {
        _unsettled.Remove(deliveryId);
        if (_hasTimedOut)
        {
            _timedOut.Remove(deliveryId);
            _hasTimedOut = _timedOut.Count > 0;
        }
    }

    private bool TrySend(
        uint first,
        uint last,
        SettleAction action,
        AmqpMap? annotations)
    {
        try
        {
            Session.Frames.WriteCoalesced(
                new DispositionFrame(
                    this,
                    Session.Channel,
                    first,
                    last,
                    action,
                    annotations,
                    Session.MaxFrameSize));
            return true;
        }
        catch (ConnectionClosedException)
        {
            // The broker delivers the message again.
            return false;
        }
    }
}
