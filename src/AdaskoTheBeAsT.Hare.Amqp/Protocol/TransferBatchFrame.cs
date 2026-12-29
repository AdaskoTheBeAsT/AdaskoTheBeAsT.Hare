using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>A contiguous slice of single-frame transfers written under one output lock.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly ref struct TransferBatchFrame<TBatch> : IOutboundFrame
    where TBatch : IOutboundMessageBatch, allows ref struct
{
    private readonly TBatch _batch;
    private readonly int _start;
    private readonly int _count;
    private readonly int _maxTotalLength;
    private readonly uint _handle;
    private readonly uint _firstDeliveryId;
    private readonly ushort _channel;
    private readonly bool _isSettled;

#pragma warning disable S107 // Zero-allocation ref struct frame carries all wire fields inline.
    public TransferBatchFrame(
        ushort channel,
        uint handle,
        uint firstDeliveryId,
        bool isSettled,
        TBatch batch,
        int start,
        int count,
        int maxTotalLength)
#pragma warning restore S107
    {
        _channel = channel;
        _handle = handle;
        _firstDeliveryId = firstDeliveryId;
        _isSettled = isSettled;
        _batch = batch;
        _start = start;
        _count = count;
        _maxTotalLength = maxTotalLength;
    }

    public void Write(PooledBufferWriter writer)
    {
        var destination = writer.GetSpan(_maxTotalLength);
        var written = 0;
        var deliveryId = _firstDeliveryId;
        for (var i = 0; i < _count; i++)
        {
            var message = _batch.Get(_start + i);
            written += TransferFrame.WriteSingleFrame(
                destination[written..],
                _channel,
                _handle,
                deliveryId,
                _isSettled,
                in message);
            deliveryId = unchecked(deliveryId + 1);
        }

        writer.Advance(written);
    }
}
