using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>Encodes many messages as one compressed entry of a publish frame.</summary>
internal static class CompressedBatchEncoder
{
    /// <summary>Returns the encoded entry without its publishing id. The caller disposes it.</summary>
    public static PooledBufferWriter Encode<TBatch>(
        TBatch batch,
        ICompressionCodec codec)
        where TBatch : struct, IMessageBatch
    {
        using var messages = new PooledBufferWriter();
        BatchEntryLayout.WriteMessages(messages, batch);
        var entry = new PooledBufferWriter();
        try
        {
            BatchEntryLayout.WriteStart(entry, codec.Compression, batch.Count);
            entry.WriteInt32(messages.WrittenCount);
            var size = entry.Reserve(sizeof(uint));
            codec.Compress(messages.WrittenMemory, entry);
            entry.PatchUInt32(size, (uint)(entry.WrittenCount - size - sizeof(uint)));
            return entry;
        }
        catch
        {
            entry.Dispose();
            throw;
        }
    }
}
