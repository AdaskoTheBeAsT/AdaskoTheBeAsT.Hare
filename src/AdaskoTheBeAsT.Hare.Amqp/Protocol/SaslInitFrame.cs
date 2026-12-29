using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Chooses a SASL mechanism and carries its first response.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct SaslInitFrame : IOutboundFrame
{
    private readonly string _mechanism;
    private readonly byte[] _response;
    private readonly string _hostname;

    public SaslInitFrame(
        string mechanism,
        byte[] response,
        string hostname)
    {
        _mechanism = mechanism;
        _response = response;
        _hostname = hostname;
    }

    public void Write(PooledBufferWriter writer)
    {
        var frame = FrameWriter.Begin(writer, channel: 0, InboundFrame.SaslType);
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.SaslInit);
        AmqpWriter.WriteSymbol(writer, _mechanism);
        AmqpWriter.WriteBinary(writer, _response);
        AmqpWriter.WriteString(writer, _hostname);
        AmqpWriter.EndCompound(writer, list, itemCount: 3);
        FrameWriter.End(writer, frame);
    }
}
