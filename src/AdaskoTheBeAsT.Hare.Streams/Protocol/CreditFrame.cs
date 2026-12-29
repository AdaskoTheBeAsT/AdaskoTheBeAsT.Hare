using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Allows the broker to send more chunks.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct CreditFrame : IOutboundFrame
{
    private readonly byte _subscriptionId;
    private readonly ushort _credit;

    public CreditFrame(
        byte subscriptionId,
        ushort credit)
    {
        _subscriptionId = subscriptionId;
        _credit = credit;
    }

    public void Write(PooledBufferWriter writer)
    {
        var start = StreamFrameWriter.Begin(writer, StreamCommandKey.Credit);
        writer.WriteByte(_subscriptionId);
        writer.WriteUInt16(_credit);
        StreamFrameWriter.End(writer, start);
    }
}
