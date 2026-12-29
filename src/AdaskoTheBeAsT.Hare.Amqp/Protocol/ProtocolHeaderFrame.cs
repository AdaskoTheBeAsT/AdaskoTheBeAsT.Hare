using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The 8 bytes that select AMQP 1.0 or its security layer.</summary>
internal readonly struct ProtocolHeaderFrame : IOutboundFrame
{
    private readonly ProtocolId _id;

    public ProtocolHeaderFrame(ProtocolId id)
    {
        _id = id;
    }

    public void Write(PooledBufferWriter writer)
    {
        writer.WriteBytes("AMQP"u8);
        writer.WriteByte((byte)_id);
        writer.WriteBytes([1, 0, 0]);
    }
}
