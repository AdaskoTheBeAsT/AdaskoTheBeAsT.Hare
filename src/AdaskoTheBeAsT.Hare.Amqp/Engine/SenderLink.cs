using System;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>A link that sends. It keeps the credit that the broker gave.</summary>
internal abstract class SenderLink : AmqpLink
{
    private const int MaxBatchFrameBytes = 256 * 1024;

    private uint _deliveryCount;
    private uint _credit;

    protected SenderLink(LinkDefinition definition)
        : base(definition)
    {
    }

    /// <summary>Gets the largest message that the broker accepts, or zero when it did not say.</summary>
    public ulong MaxMessageSize { get; private set; }

    /// <summary>Gets the number of the next message.</summary>
    public uint NextDeliveryId => _deliveryCount;

    public override void OnFlow(FlowPerformative flow)
    {
        if (flow.LinkCredit is { } linkCredit)
        {
            var limit = unchecked((flow.DeliveryCount ?? Session.InitialOutgoingId) + linkCredit);
            _credit = (uint)Math.Max(0, SerialNumber.Distance(limit, _deliveryCount));
        }

        SendWaiting();
        if (flow.Drain
            && _credit > 0)
        {
            _deliveryCount = unchecked(_deliveryCount + _credit);
            _credit = 0;
            Session.SendFlow(Handle, _deliveryCount, linkCredit: 0);
        }
        else if (flow.Echo)
        {
            Session.SendFlow(Handle, _deliveryCount, _credit);
        }
    }

    public override void OnSendWindow() => SendWaiting();

    /// <summary>Sends as much of a message as credit and window allow. The caller holds the gate.</summary>
    /// <param name="message">The message.</param>
    /// <param name="offset">The bytes that were sent. Zero means that the message did not start.</param>
    /// <returns>Whether the whole message was sent.</returns>
    public bool TrySend(
        in OutboundMessage message,
        ref long offset) =>
        TrySendCore(in message, ref offset, deferFlush: false, out _);

    /// <summary>
    /// Enqueues as much of a message as credit and window allow without flushing yet. The caller holds the gate and
    /// flushes <paramref name="flush"/> after releasing it.
    /// </summary>
    public bool TryEnqueue(
        in OutboundMessage message,
        ref long offset,
        out OutboundFlush flush) =>
        TrySendCore(in message, ref offset, deferFlush: true, out flush);

    /// <summary>Sends a message with explicit delivery-tag, transaction, resume flag, or state. The caller holds the gate.</summary>
#pragma warning disable S107 // Internal transfer hot path passes message, offset, and flush state without intermediate allocations.
    public bool TrySendCustom(
        in OutboundMessage message,
        ref long offset,
        ReadOnlyMemory<byte> deliveryTag,
        ReadOnlyMemory<byte> transactionId,
        bool isResumed,
        DeliveryState? state,
        bool? settledOverride,
        bool deferFlush,
        out OutboundFlush flush)
#pragma warning restore S107
    {
        flush = default;
        var isStart = offset == 0;
        if (!IsOpen
            || Session.SendWindow == 0
            || (isStart && _credit == 0))
        {
            return false;
        }

        var maxFrameSize = Session.MaxFrameSize;
        var hasState = state is not null || !transactionId.IsEmpty;
        var needed = TransferFrame.CountFrames(
            message.Length - offset,
            maxFrameSize,
            deliveryTag.Length,
            transactionId.Length,
            hasState);
        var count = (int)Math.Min(needed, Session.SendWindow);
        var transfer = new TransferFrame
        {
            Channel = Session.Channel,
            Handle = Handle,
            DeliveryId = isStart ? _deliveryCount : unchecked(_deliveryCount - 1),
            IsSettled = settledOverride ?? Definition.IsPreSettled,
            Message = message,
            Offset = offset,
            FrameCount = count,
            MaxFrameSize = maxFrameSize,
            DeliveryTag = deliveryTag,
            TransactionId = transactionId,
            IsResumed = isResumed,
            State = state,
        };
        var sent = deferFlush
            ? Session.TryEnqueue(transfer, count, out flush)
            : Session.TrySend(transfer);
        if (!sent)
        {
            return false;
        }

        if (isStart)
        {
            _deliveryCount = unchecked(_deliveryCount + 1);
            _credit--;
        }

        var capacity = TransferFrame.GetCapacity(
            maxFrameSize,
            deliveryTag.Length,
            transactionId.Length,
            hasState);
        offset += (long)count * capacity;
        return count == needed;
    }

    /// <summary>
    /// Enqueues a prefix of single-frame messages in one outbound write without flushing yet. The caller holds the gate
    /// and flushes <paramref name="flush"/> after releasing it.
    /// </summary>
    public int TryEnqueueBatch<TBatch>(
        scoped TBatch batch,
        int start,
        int count,
        out uint firstDeliveryId,
        out OutboundFlush flush)
        where TBatch : IOutboundMessageBatch, allows ref struct
    {
        firstDeliveryId = _deliveryCount;
        flush = default;
        if (!IsOpen
            || count <= 0
            || _credit == 0
            || Session.SendWindow == 0)
        {
            return 0;
        }

        var batchCount = MeasureSingleFramePrefix(batch, start, count, out var maxTotalLength);
        if (batchCount == 0)
        {
            return 0;
        }

        var transfer = new TransferBatchFrame<TBatch>(
            Session.Channel,
            Handle,
            _deliveryCount,
            Definition.IsPreSettled,
            batch,
            start,
            batchCount,
            maxTotalLength);
        if (!Session.TryEnqueue(transfer, batchCount, out flush))
        {
            return 0;
        }

        _deliveryCount = unchecked(_deliveryCount + (uint)batchCount);
        _credit -= (uint)batchCount;
        return batchCount;
    }

    /// <summary>Sends the messages that wait for credit or for the window.</summary>
    protected abstract void SendWaiting();

    protected override HareException? OnAttached(AttachPerformative attach)
    {
        _deliveryCount = Session.InitialOutgoingId;
        MaxMessageSize = attach.MaxMessageSize;
        return null;
    }

    private bool TrySendCore(
        in OutboundMessage message,
        ref long offset,
        bool deferFlush,
        out OutboundFlush flush)
    {
        flush = default;
        var isStart = offset == 0;
        if (!IsOpen
            || Session.SendWindow == 0
            || (isStart && _credit == 0))
        {
            return false;
        }

        var maxFrameSize = Session.MaxFrameSize;
        var needed = TransferFrame.CountFrames(message.Length - offset, maxFrameSize);
        var count = (int)Math.Min(needed, Session.SendWindow);
        var transfer = new TransferFrame
        {
            Channel = Session.Channel,
            Handle = Handle,
            DeliveryId = isStart ? _deliveryCount : unchecked(_deliveryCount - 1),
            IsSettled = Definition.IsPreSettled,
            Message = message,
            Offset = offset,
            FrameCount = count,
            MaxFrameSize = maxFrameSize,
        };
        var sent = deferFlush
            ? Session.TryEnqueue(transfer, count, out flush)
            : Session.TrySend(transfer);
        if (!sent)
        {
            return false;
        }

        if (isStart)
        {
            _deliveryCount = unchecked(_deliveryCount + 1);
            _credit--;
        }

        offset += (long)count * TransferFrame.GetCapacity(maxFrameSize);
        return count == needed;
    }

    private int MeasureSingleFramePrefix<TBatch>(
        scoped TBatch batch,
        int start,
        int count,
        out int maxTotalLength)
        where TBatch : IOutboundMessageBatch, allows ref struct
    {
        var capacity = TransferFrame.GetCapacity(Session.MaxFrameSize);
        var limit = (int)Math.Min((uint)count, Math.Min(_credit, Session.SendWindow));
        var batchCount = 0;
        maxTotalLength = 0;
        while (batchCount < limit)
        {
            var messageLength = batch.Get(start + batchCount).Length;
            if (messageLength > capacity
                || (MaxMessageSize > 0 && (ulong)messageLength > MaxMessageSize))
            {
                break;
            }

            var frameMax = TransferFrame.Overhead + (int)messageLength;
            if (batchCount > 0
                && maxTotalLength + frameMax > MaxBatchFrameBytes)
            {
                break;
            }

            maxTotalLength += frameMax;
            batchCount++;
        }

        return batchCount;
    }
}
