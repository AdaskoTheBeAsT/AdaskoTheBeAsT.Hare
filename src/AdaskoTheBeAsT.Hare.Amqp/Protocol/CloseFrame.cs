using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Closes the connection.</summary>
internal readonly struct CloseFrame : IOutboundFrame
{
    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, channel: 0);
        AmqpWriter.WriteDescriptor(writer, PerformativeCode.Close);
        writer.WriteByte(FrameWriter.List0);
        FrameWriter.End(writer, frame);
    }
}
