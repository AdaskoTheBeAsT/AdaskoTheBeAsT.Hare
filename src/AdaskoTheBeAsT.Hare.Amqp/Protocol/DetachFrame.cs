using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Closes or suspends a link.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct DetachFrame : IOutboundFrame
{
    private readonly ushort _channel;
    private readonly uint _handle;
    private readonly bool _closed;

    public DetachFrame(
        ushort channel,
        uint handle,
        bool closed = true)
    {
        _channel = channel;
        _handle = handle;
        _closed = closed;
    }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, _channel);
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Detach);
        AmqpWriter.WriteUInt32(writer, _handle);
        AmqpWriter.WriteBoolean(writer, _closed);
        AmqpWriter.EndCompound(writer, list, itemCount: 2);
        FrameWriter.End(writer, frame);
    }
}
