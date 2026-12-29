using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The connection settings of this client.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct OpenFrame : IOutboundFrame
{
    public required string ContainerId { get; init; }

    public required string Hostname { get; init; }

    public required uint MaxFrameSize { get; init; }

    public required ushort ChannelMax { get; init; }

    public required uint? IdleTimeoutMilliseconds { get; init; }

    public required AmqpMap Properties { get; init; }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, channel: 0);
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Open);
        AmqpWriter.WriteString(writer, ContainerId);
        AmqpWriter.WriteString(writer, Hostname);
        AmqpWriter.WriteUInt32(writer, MaxFrameSize);
        AmqpWriter.WriteUInt16(writer, ChannelMax);
        FrameWriter.WriteOptionalUInt32(writer, IdleTimeoutMilliseconds);
        FrameWriter.WriteNulls(writer, count: 4);
        AmqpWriter.WriteSymbolKeyedMap(writer, Properties);
        AmqpWriter.EndCompound(writer, list, itemCount: 10);
        FrameWriter.End(writer, frame);
    }
}
