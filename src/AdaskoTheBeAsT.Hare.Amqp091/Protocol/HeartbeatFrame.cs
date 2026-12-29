using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

internal readonly struct HeartbeatFrame : IOutboundFrame
{
    public void Write(PooledBufferWriter writer) =>
        writer.EndFrame(writer.BeginFrame(FrameTypes.Heartbeat, channel: 0));
}
