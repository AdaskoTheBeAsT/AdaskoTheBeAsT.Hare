using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

[StructLayout(LayoutKind.Auto)]
internal readonly struct BodyBatch : IMessageBatch
{
    private readonly ReadOnlyMemory<ReadOnlyMemory<byte>> _bodies;

    public BodyBatch(ReadOnlyMemory<ReadOnlyMemory<byte>> bodies)
    {
        _bodies = bodies;
    }

    public int Count => _bodies.Length;

    public StreamOutgoingMessage Get(int index) => new(_bodies.Span[index]);

    public bool IsPlainSequential(
        int start,
        int count) =>
        true;

    public int MeasurePlainChunk(
        int start,
        int count,
        int maxFrameSize,
        int maxPayload,
        ref int written)
    {
        var bodies = _bodies.Span.Slice(start, count);
        var chunkStart = written;
        var chunkPayload = 0;
        while (written < count)
        {
            var entryLength = (long)sizeof(ulong) + sizeof(uint) + AmqpMessage.GetDataLength(bodies[written].Length);
            if (entryLength > maxPayload)
            {
                throw PublishFrameLayout.CreateFrameTooLargeException(
                    PublishFrameLayout.HeaderLength + entryLength,
                    maxFrameSize);
            }

            if (written > chunkStart
                && chunkPayload + entryLength > maxPayload)
            {
                break;
            }

            chunkPayload += (int)entryLength;
            written++;
        }

        return chunkPayload;
    }

    public int WritePlainEntries(
        Span<byte> target,
        int start,
        int count,
        ulong firstId,
        UnconfirmedMessages? copies)
    {
        var bodies = _bodies.Span.Slice(start, count);
        var offset = 0;
        for (var i = 0; i < count; i++)
        {
            var body = bodies[i].Span;
            var id = firstId + (ulong)i;
            var dataLength = AmqpMessage.GetDataLength(body.Length);
            BinaryPrimitives.WriteUInt64BigEndian(target[offset..], id);
            offset += sizeof(ulong);
            var contentOffset = offset;
            BinaryPrimitives.WriteUInt32BigEndian(target[offset..], (uint)dataLength);
            offset += sizeof(uint);
            offset += AmqpMessage.WriteData(target[offset..], body);
            copies?.Add(id, target[contentOffset..offset], PublishFrameLayout.PlainVersion);
        }

        return offset;
    }

    public bool HasEntryDisallowedMetadata() => false;

    public long GetMinimumEntryLength()
    {
        var bodies = _bodies.Span;
        long length = 0;
        for (var i = 0; i < bodies.Length; i++)
        {
            length += sizeof(uint) + AmqpMessage.GetDataLength(bodies[i].Length);
        }

        return length;
    }

    public void WriteEntryMessages(PooledBufferWriter writer)
    {
        var bodies = _bodies.Span;
        var totalLength = checked((int)GetMinimumEntryLength());
        var target = writer.GetSpan(totalLength);
        var offset = 0;
        for (var i = 0; i < bodies.Length; i++)
        {
            var body = bodies[i].Span;
            var dataLength = AmqpMessage.GetDataLength(body.Length);
            BinaryPrimitives.WriteUInt32BigEndian(target[offset..], (uint)dataLength);
            offset += sizeof(uint);
            offset += AmqpMessage.WriteData(target[offset..], body);
        }

        writer.Advance(offset);
    }
}
