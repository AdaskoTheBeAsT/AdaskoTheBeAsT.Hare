using System;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>Writes several individual <c>basic.ack</c> frames under one output lock.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly ref struct SettleBatchFrame : IOutboundFrame
{
    private readonly ReadOnlySpan<ulong> _deliveryTags;
    private readonly ushort _channel;

    public SettleBatchFrame(
        ushort channel,
        ReadOnlySpan<ulong> deliveryTags)
    {
        _channel = channel;
        _deliveryTags = deliveryTags;
    }

    public void Write(PooledBufferWriter writer)
    {
        var totalBytes = _deliveryTags.Length * SettleFrame.FrameSize;
        var span = writer.GetSpan(totalBytes);
        for (var i = 0; i < _deliveryTags.Length; i++)
        {
            SettleFrame.WriteAck(
                span.Slice(i * SettleFrame.FrameSize, SettleFrame.FrameSize),
                _channel,
                _deliveryTags[i]);
        }

        writer.Advance(totalBytes);
    }
}
