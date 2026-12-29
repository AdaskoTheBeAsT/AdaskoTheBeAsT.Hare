using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The sender's answer to an outcome that the broker sent without settling the messages.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct SettledFrame : IOutboundFrame
{
    private readonly ushort _channel;
    private readonly uint _first;
    private readonly uint _last;

    public SettledFrame(
        ushort channel,
        uint first,
        uint last)
    {
        _channel = channel;
        _first = first;
        _last = last;
    }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, _channel);
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Disposition);
        AmqpWriter.WriteBoolean(writer, value: false);
        AmqpWriter.WriteUInt32(writer, _first);
        AmqpWriter.WriteUInt32(writer, _last);
        AmqpWriter.WriteBoolean(writer, value: true);
        AmqpWriter.EndCompound(writer, list, itemCount: 4);
        FrameWriter.End(writer, frame);
    }
}
