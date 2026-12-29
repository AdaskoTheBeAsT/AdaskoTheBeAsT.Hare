using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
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

    // Both are guarded by the gate of the session.
    private readonly HashSet<uint> _unsettled = [];
    private readonly HashSet<uint> _timedOut = [];
    private volatile bool _hasTimedOut;

    public ConsumerLink(
        LinkDefinition definition,
        int credit,
        ConsumerDispatcher dispatcher,
        ActiveStateNotifier? activeState)
        : base(definition, credit)
    {
        _dispatcher = dispatcher;
        _activeState = activeState;
    }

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

    /// <summary>
    /// Tells the broker what happened to a message and makes place for a new one. It does nothing when the link is
    /// closed.
    /// </summary>
    public void Settle(
        uint deliveryId,
        SettleAction action,
        AmqpMap? annotations = null)
    {
        lock (Session.Gate)
        {
            if (IsOpen && (Definition.IsPreSettled || TrySend(deliveryId, deliveryId, action, annotations)))
            {
                Forget(deliveryId);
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
                    Forget(unchecked(first + (uint)i));
                }
            }

            CompleteMany(count);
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

    protected override HareException? OnAttached(AttachPerformative attach)
    {
        // Going on without a filter would deliver the wrong messages.
        var ignored = FilterSupport.FindIgnored(Definition.Filter, attach.Filter, Session.BrokerVersion);
        return ignored.Length == 0
            ? base.OnAttached(attach)
            : new BrokerException($"The broker does not support or accept these filters: {string.Join(", ", ignored)}.")
            {
                Condition = ErrorCondition.NotImplemented,
            };
    }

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
        base.OnClosed(reason);
        _dispatcher.Drop(this);
        _activeState?.Set(isActive: false);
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
