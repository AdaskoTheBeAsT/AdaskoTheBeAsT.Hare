using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Starts a session on a channel.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct BeginFrame : IOutboundFrame
{
    public required ushort Channel { get; init; }

    public required uint NextOutgoingId { get; init; }

    public required uint IncomingWindow { get; init; }

    public required uint OutgoingWindow { get; init; }

    public required uint HandleMax { get; init; }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, Channel);
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Begin);
        AmqpWriter.WriteNull(writer);
        AmqpWriter.WriteUInt32(writer, NextOutgoingId);
        AmqpWriter.WriteUInt32(writer, IncomingWindow);
        AmqpWriter.WriteUInt32(writer, OutgoingWindow);
        AmqpWriter.WriteUInt32(writer, HandleMax);
        AmqpWriter.EndCompound(writer, list, itemCount: 5);
        FrameWriter.End(writer, frame);
    }
}
