using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>The messages of one batch call.</summary>
internal interface IMessageBatch
{
    int Count { get; }

    StreamOutgoingMessage Get(int index);

    bool IsPlainSequential(
        int start,
        int count);

    int MeasurePlainChunk(
        int start,
        int count,
        int maxFrameSize,
        int maxPayload,
        ref int written);

    int WritePlainEntries(
        Span<byte> target,
        int start,
        int count,
        ulong firstId,
        UnconfirmedMessages? copies);

    bool HasEntryDisallowedMetadata();

    long GetMinimumEntryLength();

    void WriteEntryMessages(PooledBufferWriter writer);
}
