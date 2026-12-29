using System;
using System.Collections.Generic;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Rpc;

/// <summary>Sends RPC request messages and reports immediate broker rejections to the waiting caller.</summary>
internal sealed class DirectReplySenderLink : SenderLink
{
    private readonly Action<AmqpValue, Exception> _onRejected;
    private readonly Queue<(AmqpValue CorrelationId, OutboundMessage Message)> _waiting = new();
    private readonly Dictionary<uint, AmqpValue> _inFlight = [];
    private long _offset;

    public DirectReplySenderLink(
        AmqpAddress? address,
        Action<AmqpValue, Exception> onRejected)
        : base(DirectReplyNode.CreateSenderLink(address))
    {
        _onRejected = onRejected;
    }

    public void Send(
        AmqpValue correlationId,
        OutboundMessage request)
    {
        if (MaxMessageSize > 0
            && (ulong)request.Length > MaxMessageSize)
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The request has {request.Length} bytes. The broker accepts at most {MaxMessageSize}."));
        }

        _waiting.Enqueue((correlationId, request));
        SendWaiting();
    }

    public override void OnDisposition(DispositionPerformative disposition)
    {
        if (disposition.Outcome is null
            && !disposition.IsSettled)
        {
            return;
        }

        var end = unchecked(disposition.Last + 1);
        for (var id = disposition.First; SerialNumber.Distance(end, id) > 0; id = unchecked(id + 1))
        {
            if (!_inFlight.Remove(id, out var correlationId))
            {
                continue;
            }

            if (disposition.Outcome != AmqpOutcome.Accepted)
            {
                _onRejected(correlationId, CreateRejection(disposition));
            }
        }
    }

    protected override void SendWaiting()
    {
        while (_waiting.TryPeek(out var item))
        {
            var isStart = _offset == 0;
            var deliveryId = NextDeliveryId;
            if (!TrySend(item.Message, ref _offset))
            {
                if (isStart && _offset > 0)
                {
                    _inFlight[deliveryId] = item.CorrelationId;
                }

                return;
            }

            if (isStart)
            {
                _inFlight[deliveryId] = item.CorrelationId;
            }

            _waiting.Dequeue();
            _offset = 0;
        }
    }

    protected override void OnClosed(HareException reason)
    {
        _waiting.Clear();
        _inFlight.Clear();
    }

    private static Exception CreateRejection(DispositionPerformative disposition)
    {
        if (disposition.Outcome is not { } outcome)
        {
            return new PublishOutcomeUnknownException("The broker settled the request without an outcome.");
        }

        var error = disposition.Error;
        var details = error is null ? "." : $": {error}";
        var message = outcome == AmqpOutcome.Released
            ? "The broker released the request, because no queue is bound for it."
            : $"The broker answered the request with the outcome {outcome}{details}";
        return new AmqpPublishRejectedException(message)
        {
            Outcome = outcome,
            Condition = error?.Condition,
        };
    }
}
