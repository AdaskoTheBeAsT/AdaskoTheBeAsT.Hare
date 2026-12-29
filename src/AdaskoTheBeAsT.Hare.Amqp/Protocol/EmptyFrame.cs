using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>A frame without a body, which is the AMQP 1.0 heartbeat.</summary>
internal readonly struct EmptyFrame : IOutboundFrame
{
    public void Write(PooledBufferWriter writer) => FrameWriter.End(writer, FrameWriter.Begin(writer, channel: 0));
}
