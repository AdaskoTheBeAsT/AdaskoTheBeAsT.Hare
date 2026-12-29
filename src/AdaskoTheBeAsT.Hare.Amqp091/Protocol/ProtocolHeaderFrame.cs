using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>The eight bytes that open a connection. They are not a frame in the sense of the protocol.</summary>
internal readonly struct ProtocolHeaderFrame : IOutboundFrame
{
    public void Write(PooledBufferWriter writer) => writer.WriteBytes("AMQP\0\0\u0009\u0001"u8);
}
