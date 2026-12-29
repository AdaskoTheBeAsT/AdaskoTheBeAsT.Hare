using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>The parts of an entry with many messages: type, message count, two lengths, messages.</summary>
internal static class BatchEntryLayout
{
    public const int HeaderLength = 1 + sizeof(ushort) + (2 * sizeof(uint));

    private const byte BatchFlag = 0x80;
    private const int CompressionShift = 4;

    /// <summary>Throws when the messages cannot be one entry.</summary>
    public static void Validate<TBatch>(TBatch batch)
        where TBatch : struct, IMessageBatch
    {
        if (batch.Count is 0 or > ushort.MaxValue)
        {
            throw new ArgumentException("A batch that is stored as one entry has 1 to 65535 messages.", nameof(batch));
        }

        if (batch.HasEntryDisallowedMetadata())
        {
            throw new ArgumentException(
                "Messages of a batch that is stored as one entry cannot have a filter value or a publishing id.",
                nameof(batch));
        }
    }

    /// <summary>Gets a length that the messages have at least, without encoding them.</summary>
    public static long GetMinimumLength<TBatch>(TBatch batch)
        where TBatch : struct, IMessageBatch =>
        batch.GetMinimumEntryLength();

    /// <summary>Writes the part before the uncompressed length.</summary>
    public static void WriteStart(
        PooledBufferWriter writer,
        StreamCompression compression,
        int count)
    {
        writer.WriteByte((byte)(BatchFlag | ((int)compression << CompressionShift)));
        writer.WriteUInt16((ushort)count);
    }

    public static void WriteMessages<TBatch>(
        PooledBufferWriter writer,
        TBatch batch)
        where TBatch : struct, IMessageBatch =>
        batch.WriteEntryMessages(writer);
}
