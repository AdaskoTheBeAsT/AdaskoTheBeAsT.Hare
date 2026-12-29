using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Ends a session.</summary>
internal readonly struct EndFrame : IOutboundFrame
{
    private readonly ushort _channel;

    public EndFrame(ushort channel)
    {
        _channel = channel;
    }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, _channel);
        AmqpWriter.WriteDescriptor(writer, PerformativeCode.End);
        writer.WriteByte(FrameWriter.List0);
        FrameWriter.End(writer, frame);
    }
}
