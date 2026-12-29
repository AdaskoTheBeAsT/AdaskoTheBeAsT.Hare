using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Rpc;

/// <summary>Receives replies on a dynamic direct reply-to (or explicit) terminus and matches by correlation-id.</summary>
internal sealed class DirectReplyReceiverLink : ReceiverLink
{
    private readonly Dictionary<AmqpValue, TaskCompletionSource<AmqpMessage>> _pending = [];

    public DirectReplyReceiverLink(
        AmqpAddress? replyToAddress,
        int credit)
        : base(DirectReplyNode.CreateReceiverLink(replyToAddress), credit)
    {
    }

    public string? ReplyToAddress { get; private set; }

    public Task<AmqpMessage> ExpectAsync(AmqpValue correlationId)
    {
        var pending = new TaskCompletionSource<AmqpMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!_pending.TryAdd(correlationId, pending))
        {
            throw new InvalidOperationException($"A request with correlation-id '{correlationId}' is already pending.");
        }

        return pending.Task;
    }

    public void FailPending(
        AmqpValue correlationId,
        Exception exception)
    {
        if (_pending.Remove(correlationId, out var pending))
        {
            pending.TrySetException(exception);
            _ = pending.Task.Exception;
        }
    }

    public void Forget(AmqpValue correlationId) => _pending.Remove(correlationId);

    protected override HareException? OnAttached(AttachPerformative attach)
    {
        var address = attach.SourceAddress ?? Definition.SourceAddress;
        if (string.IsNullOrEmpty(address))
        {
            return new HareProtocolException(
                "The broker did not return a reply-to address for the direct reply-to link.");
        }

        ReplyToAddress = address;
        return base.OnAttached(attach);
    }

    protected override void OnMessage(in ReceivedMessage message)
    {
        TaskCompletionSource<AmqpMessage>? pending = null;
        AmqpMessage? reply = null;
        try
        {
            var view = AmqpMessageView.Parse(message.Encoded);
            var properties = view.GetProperties();
            if (properties is not null
                && !properties.CorrelationId.IsNull
                && _pending.Remove(properties.CorrelationId, out pending))
            {
                reply = DirectReplyNode.CopyMessage(in view);
            }
        }
        finally
        {
            message.Block.Release();
        }

        CompleteOne();
        if (pending is not null
            && reply is not null)
        {
            pending.TrySetResult(reply);
        }
    }

    protected override void OnClosed(HareException reason)
    {
        base.OnClosed(reason);
        foreach (var pending in _pending.Values)
        {
            pending.TrySetException(reason);
            _ = pending.Task.Exception;
        }

        _pending.Clear();
    }
}
