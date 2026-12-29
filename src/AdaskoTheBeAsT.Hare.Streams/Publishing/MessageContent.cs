using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>One message.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct MessageContent : IPublishContent
{
    private readonly StreamOutgoingMessage _message;

    public MessageContent(StreamOutgoingMessage message)
    {
        _message = message;
    }

    public bool Supports(ushort version) => version == PublishFrameLayout.FilterVersion || _message.FilterValue is null;

    public long GetMinimumLength() => sizeof(uint) + _message.BodyLength;

    public void Write(
        PooledBufferWriter writer,
        ushort version)
    {
        if (version == PublishFrameLayout.FilterVersion)
        {
            StreamFrameWriter.WriteString(writer, _message.FilterValue);
        }

        _message.WriteLengthPrefixed(writer);
    }

    public int WriteEntry(
        PooledBufferWriter writer,
        ulong publishingId,
        ushort version)
    {
        if (version == PublishFrameLayout.PlainVersion
            && _message.IsPlainBody)
        {
            var body = _message.PlainBody.Span;
            var dataLength = AmqpMessage.GetDataLength(body.Length);
            var totalLength = sizeof(ulong) + sizeof(uint) + dataLength;
            var contentStart = writer.WrittenCount + sizeof(ulong);
            var target = writer.GetSpan(totalLength);
            BinaryPrimitives.WriteUInt64BigEndian(target, publishingId);
            BinaryPrimitives.WriteUInt32BigEndian(target[sizeof(ulong)..], (uint)dataLength);
            AmqpMessage.WriteData(target[(sizeof(ulong) + sizeof(uint))..], body);
            writer.Advance(totalLength);
            return contentStart;
        }

        writer.WriteUInt64(publishingId);
        var start = writer.WrittenCount;
        if (version == PublishFrameLayout.FilterVersion)
        {
            StreamFrameWriter.WriteString(writer, _message.FilterValue);
        }

        _message.WriteLengthPrefixed(writer);
        return start;
    }
}
