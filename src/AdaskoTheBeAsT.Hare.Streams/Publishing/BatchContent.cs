using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>Many messages as one entry without compression, written without an intermediate copy.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct BatchContent<TBatch> : IPublishContent
    where TBatch : struct, IMessageBatch
{
    private readonly TBatch _batch;

    public BatchContent(TBatch batch)
    {
        _batch = batch;
    }

    public bool Supports(ushort version) => version == PublishFrameLayout.PlainVersion;

    public long GetMinimumLength() => BatchEntryLayout.HeaderLength + BatchEntryLayout.GetMinimumLength(_batch);

    public void Write(
        PooledBufferWriter writer,
        ushort version)
    {
        BatchEntryLayout.WriteStart(writer, StreamCompression.None, _batch.Count);
        var lengths = writer.Reserve(2 * sizeof(uint));
        var start = writer.WrittenCount;
        BatchEntryLayout.WriteMessages(writer, _batch);
        var length = (uint)(writer.WrittenCount - start);
        writer.PatchUInt32(lengths, length);
        writer.PatchUInt32(lengths + sizeof(uint), length);
    }

    public int WriteEntry(
        PooledBufferWriter writer,
        ulong publishingId,
        ushort version)
    {
        writer.WriteUInt64(publishingId);
        var contentStart = writer.WrittenCount;
        Write(writer, version);
        return contentStart;
    }
}
