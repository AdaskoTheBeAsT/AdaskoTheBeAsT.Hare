using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>A <c>basic.ack</c>, <c>basic.nack</c> or <c>basic.reject</c>.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct SettleFrame : IOutboundFrame
{
    internal const int FrameSize = 21;

    private const uint PayloadSize = 13;

    private readonly ushort _channel;
    private readonly uint _method;
    private readonly ulong _deliveryTag;
    private readonly bool _multiple;
    private readonly bool _requeue;

    public SettleFrame(
        ushort channel,
        uint method,
        ulong deliveryTag,
        bool multiple,
        bool requeue)
    {
        _channel = channel;
        _method = method;
        _deliveryTag = deliveryTag;
        _multiple = multiple;
        _requeue = requeue;
    }

    public void Write(PooledBufferWriter writer)
    {
        byte flags = 0;
        if (_method == MethodIds.BasicReject)
        {
            if (_requeue)
            {
                flags = 1;
            }
        }
        else
        {
            if (_multiple)
            {
                flags |= 1;
            }

            if (_requeue && _method == MethodIds.BasicNack)
            {
                flags |= 2;
            }
        }

        var span = writer.GetSpan(FrameSize);
        span[0] = FrameTypes.Method;
        BinaryPrimitives.WriteUInt16BigEndian(span.Slice(1, sizeof(ushort)), _channel);
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(3, sizeof(uint)), PayloadSize);
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(7, sizeof(uint)), _method);
        BinaryPrimitives.WriteUInt64BigEndian(span.Slice(11, sizeof(ulong)), _deliveryTag);
        span[19] = flags;
        span[20] = FrameTypes.End;
        writer.Advance(FrameSize);
    }

    internal static void WriteAck(
        Span<byte> destination,
        ushort channel,
        ulong deliveryTag)
    {
        destination[0] = FrameTypes.Method;
        BinaryPrimitives.WriteUInt16BigEndian(destination.Slice(1, sizeof(ushort)), channel);
        BinaryPrimitives.WriteUInt32BigEndian(destination.Slice(3, sizeof(uint)), PayloadSize);
        BinaryPrimitives.WriteUInt32BigEndian(destination.Slice(7, sizeof(uint)), MethodIds.BasicAck);
        BinaryPrimitives.WriteUInt64BigEndian(destination.Slice(11, sizeof(ulong)), deliveryTag);
        destination[19] = 0;
        destination[20] = FrameTypes.End;
    }
}
