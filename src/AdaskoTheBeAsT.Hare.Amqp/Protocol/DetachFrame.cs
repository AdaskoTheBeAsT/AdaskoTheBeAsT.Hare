using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Closes a link.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct DetachFrame : IOutboundFrame
{
    private readonly ushort _channel;
    private readonly uint _handle;

    public DetachFrame(
        ushort channel,
        uint handle)
    {
        _channel = channel;
        _handle = handle;
    }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, _channel);
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Detach);
        AmqpWriter.WriteUInt32(writer, _handle);
        AmqpWriter.WriteBoolean(writer, value: true);
        AmqpWriter.EndCompound(writer, list, itemCount: 2);
        FrameWriter.End(writer, frame);
    }
}
