using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>
/// Tells the broker where an activated single active consumer starts. Without an offset it confirms that the consumer
/// stopped.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct ConsumerUpdateResponseFrame : IOutboundFrame
{
    private readonly uint _correlationId;
    private readonly StreamOffset? _offset;

    public ConsumerUpdateResponseFrame(
        uint correlationId,
        StreamOffset? offset)
    {
        _correlationId = correlationId;
        _offset = offset;
    }

    public void Write(PooledBufferWriter writer)
    {
        var start = StreamFrameWriter.Begin(writer, StreamCommandKey.ConsumerUpdate | StreamCommandKey.ResponseFlag);
        writer.WriteUInt32(_correlationId);
        writer.WriteUInt16((ushort)StreamResponseCode.Ok);
        if (_offset is { } offset)
        {
            offset.Write(writer);
        }
        else
        {
            writer.WriteUInt16(0);
        }

        StreamFrameWriter.End(writer, start);
    }
}
