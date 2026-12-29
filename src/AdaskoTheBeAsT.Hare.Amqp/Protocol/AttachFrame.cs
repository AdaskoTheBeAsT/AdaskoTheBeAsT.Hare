using System.Collections.Generic;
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
        WriteUnsettled(writer, _definition.Unsettled);
        WriteOptionalTrue(writer, _definition.IncompleteUnsettled);
        FrameWriter.WriteOptionalUInt32(writer, _definition.IsReceiver ? null : _initialDeliveryCount);
        FrameWriter.WriteNulls(writer, count: 3);
        FrameWriter.WriteOptionalSymbolMap(writer, _definition.Properties);
        AmqpWriter.EndCompound(writer, list, itemCount: 14);
        FrameWriter.EndLimited(writer, frame, _maxFrameSize);
    }

    private static void WriteOptionalTrue(
        PooledBufferWriter writer,
        bool value)
    {
        if (value)
        {
            AmqpWriter.WriteBoolean(writer, value: true);
        }
        else
        {
            AmqpWriter.WriteNull(writer);
        }
    }

    private static void WriteUnsettled(
        PooledBufferWriter writer,
        IReadOnlyDictionary<DeliveryTag, DeliveryState?>? unsettled)
    {
        if (unsettled is null or { Count: 0 })
        {
            AmqpWriter.WriteNull(writer);
            return;
        }

        var map = AmqpWriter.BeginMap(writer);
        foreach (var (tag, state) in unsettled)
        {
            AmqpWriter.WriteBinary(writer, tag.Span);
            if (state is null)
            {
                AmqpWriter.WriteNull(writer);
            }
            else
            {
                state.Write(writer);
            }
        }

        AmqpWriter.EndCompound(writer, map, unsettled.Count * 2);
    }

    private void WriteSource(PooledBufferWriter writer)
    {
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Source);
        AmqpWriter.WriteString(writer, _definition.SourceAddress);
        FrameWriter.WriteOptionalUInt32(writer, _definition.SourceDurability);
        FrameWriter.WriteOptionalSymbol(writer, _definition.SourceExpiryPolicy);
        FrameWriter.WriteOptionalUInt32(writer, _definition.SourceTimeout);
        WriteOptionalTrue(writer, _definition.SourceDynamic);
        FrameWriter.WriteNulls(writer, count: 2);
        FrameWriter.WriteOptionalSymbolMap(writer, _definition.Filter);
        if (_definition.SourceOutcomes is null
            && _definition.SourceCapabilities is null)
        {
            AmqpWriter.EndCompound(writer, list, itemCount: 8);
            return;
        }

        AmqpWriter.WriteNull(writer);
        FrameWriter.WriteOptionalSymbols(writer, _definition.SourceOutcomes);
        FrameWriter.WriteOptionalSymbols(writer, _definition.SourceCapabilities);
        AmqpWriter.EndCompound(writer, list, itemCount: 11);
    }

    private void WriteTarget(PooledBufferWriter writer)
    {
        if (_definition.TargetIsCoordinator)
        {
            var coordinator = FrameWriter.BeginPerformative(writer, PerformativeCode.Coordinator);
            FrameWriter.WriteOptionalSymbols(writer, _definition.TargetCapabilities);
            AmqpWriter.EndCompound(writer, coordinator, itemCount: 1);
            return;
        }

        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Target);
        AmqpWriter.WriteString(writer, _definition.TargetAddress);
        if (_definition.TargetDurability is null
            && _definition.TargetExpiryPolicy is null
            && _definition.TargetTimeout is null
            && !_definition.TargetDynamic
            && _definition.TargetCapabilities is null)
        {
            AmqpWriter.EndCompound(writer, list, itemCount: 1);
            return;
        }

        FrameWriter.WriteOptionalUInt32(writer, _definition.TargetDurability);
        FrameWriter.WriteOptionalSymbol(writer, _definition.TargetExpiryPolicy);
        FrameWriter.WriteOptionalUInt32(writer, _definition.TargetTimeout);
        WriteOptionalTrue(writer, _definition.TargetDynamic);
        AmqpWriter.WriteNull(writer);
        FrameWriter.WriteOptionalSymbols(writer, _definition.TargetCapabilities);
        AmqpWriter.EndCompound(writer, list, itemCount: 7);
    }
}
