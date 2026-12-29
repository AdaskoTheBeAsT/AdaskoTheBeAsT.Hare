using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

internal readonly struct HeartbeatFrame : IOutboundFrame
{
    public void Write(PooledBufferWriter writer) =>
        StreamFrameWriter.End(writer, StreamFrameWriter.Begin(writer, StreamCommandKey.Heartbeat));
}
