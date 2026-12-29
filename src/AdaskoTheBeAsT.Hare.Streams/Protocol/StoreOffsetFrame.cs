using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Stores the position of a named consumer. The broker does not answer.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct StoreOffsetFrame : IOutboundFrame
{
    private readonly string _reference;
    private readonly string _stream;
    private readonly ulong _offset;

    public StoreOffsetFrame(
        string reference,
        string stream,
        ulong offset)
    {
        _reference = reference;
        _stream = stream;
        _offset = offset;
    }

    public void Write(PooledBufferWriter writer)
    {
        var start = StreamFrameWriter.Begin(writer, StreamCommandKey.StoreOffset);
        StreamFrameWriter.WriteString(writer, _reference);
        StreamFrameWriter.WriteString(writer, _stream);
        writer.WriteUInt64(_offset);
        StreamFrameWriter.End(writer, start);
    }
}
