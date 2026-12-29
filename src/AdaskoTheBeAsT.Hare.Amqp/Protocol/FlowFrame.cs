using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Tells the broker the flow state of a session and, with a handle, of one of its links.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct FlowFrame : IOutboundFrame
{
    public required ushort Channel { get; init; }

    public required uint NextIncomingId { get; init; }

    public required uint IncomingWindow { get; init; }

    public required uint NextOutgoingId { get; init; }

    public required uint OutgoingWindow { get; init; }

    public uint? Handle { get; init; }

    public uint? DeliveryCount { get; init; }

    public uint? LinkCredit { get; init; }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, Channel);
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Flow);
        AmqpWriter.WriteUInt32(writer, NextIncomingId);
        AmqpWriter.WriteUInt32(writer, IncomingWindow);
        AmqpWriter.WriteUInt32(writer, NextOutgoingId);
        AmqpWriter.WriteUInt32(writer, OutgoingWindow);
        var count = 4;
        if (Handle is { } handle)
        {
            AmqpWriter.WriteUInt32(writer, handle);
            FrameWriter.WriteOptionalUInt32(writer, DeliveryCount);
            FrameWriter.WriteOptionalUInt32(writer, LinkCredit);
            count = 7;
        }

        AmqpWriter.EndCompound(writer, list, count);
        FrameWriter.End(writer, frame);
    }
}
