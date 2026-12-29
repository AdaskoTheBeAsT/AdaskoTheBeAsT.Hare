using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Answers a close that the broker asked for.</summary>
internal readonly struct CloseResponseFrame : IOutboundFrame
{
    private readonly uint _correlationId;

    public CloseResponseFrame(uint correlationId)
    {
        _correlationId = correlationId;
    }

    public void Write(PooledBufferWriter writer)
    {
        var start = StreamFrameWriter.Begin(writer, StreamCommandKey.Close | StreamCommandKey.ResponseFlag);
        writer.WriteUInt32(_correlationId);
        writer.WriteUInt16((ushort)StreamResponseCode.Ok);
        StreamFrameWriter.End(writer, start);
    }
}
