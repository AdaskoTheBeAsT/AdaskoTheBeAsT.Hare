using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Attaches a link.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct AttachFrame : IOutboundFrame
{
    private const byte SenderUnsettled = 0;
    private const byte SenderSettled = 1;
    private const byte ReceiverSettlesFirst = 0;

    private readonly ushort _channel;
    private readonly uint _handle;
    private readonly LinkDefinition _definition;
    private readonly uint _initialDeliveryCount;
    private readonly int _maxFrameSize;

    public AttachFrame(
        ushort channel,
        uint handle,
        LinkDefinition definition,
        uint initialDeliveryCount,
        int maxFrameSize)
    {
        _channel = channel;
        _handle = handle;
        _definition = definition;
        _initialDeliveryCount = initialDeliveryCount;
        _maxFrameSize = maxFrameSize;
    }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, _channel);
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Attach);
        AmqpWriter.WriteString(writer, _definition.Name);
        AmqpWriter.WriteUInt32(writer, _handle);
        AmqpWriter.WriteBoolean(writer, _definition.IsReceiver);
        AmqpWriter.WriteUInt8(writer, _definition.IsPreSettled ? SenderSettled : SenderUnsettled);
        AmqpWriter.WriteUInt8(writer, ReceiverSettlesFirst);
        WriteSource(writer);
        WriteTarget(writer);
        FrameWriter.WriteNulls(writer, count: 2);
        FrameWriter.WriteOptionalUInt32(writer, _definition.IsReceiver ? null : _initialDeliveryCount);
        FrameWriter.WriteNulls(writer, count: 3);
        FrameWriter.WriteOptionalSymbolMap(writer, _definition.Properties);
        AmqpWriter.EndCompound(writer, list, itemCount: 14);
        FrameWriter.EndLimited(writer, frame, _maxFrameSize);
    }

    private void WriteSource(PooledBufferWriter writer)
    {
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Source);
        AmqpWriter.WriteString(writer, _definition.SourceAddress);
        FrameWriter.WriteNulls(writer, count: 6);
        FrameWriter.WriteOptionalSymbolMap(writer, _definition.Filter);
        AmqpWriter.EndCompound(writer, list, itemCount: 8);
    }

    private void WriteTarget(PooledBufferWriter writer)
    {
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Target);
        AmqpWriter.WriteString(writer, _definition.TargetAddress);
        AmqpWriter.EndCompound(writer, list, itemCount: 1);
    }
}
