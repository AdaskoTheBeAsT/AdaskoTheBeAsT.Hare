using System;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>
/// Retires a delivery inside an AMQP 1.0 transaction by sending <c>transactional-state</c> with <c>settled=false</c>.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct TransactionalDispositionFrame : IOutboundFrame
{
    private const int FieldCount = 5;

    private readonly ushort _channel;
    private readonly uint _first;
    private readonly uint _last;
    private readonly SettleAction _action;
    private readonly AmqpMap? _annotations;
    private readonly ReadOnlyMemory<byte> _transactionId;
    private readonly int _maxFrameSize;

    public TransactionalDispositionFrame(
        ushort channel,
        uint deliveryId,
        SettleAction action,
        AmqpMap? annotations,
        ReadOnlyMemory<byte> transactionId,
        int maxFrameSize)
        : this(channel, deliveryId, deliveryId, action, annotations, transactionId, maxFrameSize)
    {
    }

    public TransactionalDispositionFrame(
        ushort channel,
        uint first,
        uint last,
        SettleAction action,
        AmqpMap? annotations,
        ReadOnlyMemory<byte> transactionId,
        int maxFrameSize)
    {
        _channel = channel;
        _first = first;
        _last = last;
        _action = action;
        _annotations = annotations;
        _transactionId = transactionId;
        _maxFrameSize = maxFrameSize;
    }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, _channel);
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Disposition);
        AmqpWriter.WriteBoolean(writer, value: true);
        AmqpWriter.WriteUInt32(writer, _first);
        AmqpWriter.WriteUInt32(writer, _last);
        AmqpWriter.WriteBoolean(writer, value: false);
        var txnState = FrameWriter.BeginPerformative(writer, PerformativeCode.TransactionalState);
        AmqpWriter.WriteBinary(writer, _transactionId.Span);
        DeliveryState.FromSettleAction(_action, _annotations).Write(writer);
        AmqpWriter.EndCompound(writer, txnState, itemCount: 2);
        AmqpWriter.EndCompound(writer, list, FieldCount);
        FrameWriter.EndLimited(writer, frame, _maxFrameSize);
    }
}
