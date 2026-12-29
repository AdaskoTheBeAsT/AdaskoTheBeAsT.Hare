using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

[StructLayout(LayoutKind.Auto)]
internal readonly struct MessageBatch : IMessageBatch
{
    private readonly ReadOnlyMemory<StreamOutgoingMessage> _messages;

    public MessageBatch(ReadOnlyMemory<StreamOutgoingMessage> messages)
    {
        _messages = messages;
    }

    public int Count => _messages.Length;

    public StreamOutgoingMessage Get(int index) => _messages.Span[index];

    public bool IsPlainSequential(
        int start,
        int count)
    {
        var messages = _messages.Span.Slice(start, count);
        for (var i = 0; i < messages.Length; i++)
        {
            var message = messages[i];
            if (!message.IsPlainBody
                || message.FilterValue is not null
                || message.PublishingId is not null)
            {
                return false;
            }
        }

        return true;
    }

    public int MeasurePlainChunk(
        int start,
        int count,
        int maxFrameSize,
        int maxPayload,
        ref int written)
    {
        var messages = _messages.Span.Slice(start, count);
        var chunkStart = written;
        var chunkPayload = 0;
        while (written < count)
        {
            var entryLength = (long)sizeof(ulong)
                              + sizeof(uint)
                              + AmqpMessage.GetDataLength(messages[written].BodyLength);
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
        var messages = _messages.Span.Slice(start, count);
        var offset = 0;
        for (var i = 0; i < count; i++)
        {
            var body = messages[i].PlainBody.Span;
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

    public bool HasEntryDisallowedMetadata()
    {
        var messages = _messages.Span;
        for (var i = 0; i < messages.Length; i++)
        {
            if (messages[i] is not { FilterValue: null, PublishingId: null })
            {
                return true;
            }
        }

        return false;
    }

    public long GetMinimumEntryLength()
    {
        var messages = _messages.Span;
        long length = 0;
        for (var i = 0; i < messages.Length; i++)
        {
            length += sizeof(uint) + messages[i].BodyLength;
        }

        return length;
    }

    public void WriteEntryMessages(PooledBufferWriter writer)
    {
        var messages = _messages.Span;
        for (var i = 0; i < messages.Length; i++)
        {
            messages[i].WriteLengthPrefixed(writer);
        }
    }
}
