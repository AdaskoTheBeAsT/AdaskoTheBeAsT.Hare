using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>
/// A contiguous slice of plain-body messages without filter values that fits into one publish frame, written under a
/// single output lock and coalesced into an existing unsent frame when possible.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly ref struct PlainBatchSegmentFrame<TBatch> : ICoalescingFrame
    where TBatch : struct, IMessageBatch
{
    private readonly PublisherLink _link;
    private readonly TBatch _batch;
    private readonly int _start;
    private readonly ReadOnlySpan<ulong> _ids;
    private readonly int _payloadLength;
    private readonly UnconfirmedMessages? _copies;

    public PlainBatchSegmentFrame(
        PublisherLink link,
        TBatch batch,
        int start,
        ReadOnlySpan<ulong> ids,
        int payloadLength,
        UnconfirmedMessages? copies)
    {
        _link = link;
        _batch = batch;
        _start = start;
        _ids = ids;
        _payloadLength = payloadLength;
        _copies = copies;
    }

    public object Source => _link;

    public void Write(PooledBufferWriter writer)
    {
        var start = PublishFrameLayout.Begin(writer, _link.Id, PublishFrameLayout.PlainVersion, _ids.Length);
        WriteEntries(writer);
        PublishFrameLayout.End(writer, start, _link.Connection.MaxFrameSize);
    }

    public bool TryAppend(
        PooledBufferWriter writer,
        int frameStart)
    {
        var maxFrameSize = _link.Connection.MaxFrameSize;
        if (PublishFrameLayout.ReadVersion(writer, frameStart) != PublishFrameLayout.PlainVersion
            || !PublishFrameLayout.HasRoom(writer, frameStart, _payloadLength, maxFrameSize))
        {
            return false;
        }

        WriteEntries(writer);
        return PublishFrameLayout.TryExtend(writer, frameStart, maxFrameSize, (uint)_ids.Length);
    }

    private void WriteEntries(PooledBufferWriter writer)
    {
        var baseOffset = writer.WrittenCount;
        var target = writer.GetSpan(_payloadLength);
        var offset = 0;
        for (var i = 0; i < _ids.Length; i++)
        {
            var body = _batch.Get(_start + i).PlainBody.Span;
            var dataLength = AmqpMessage.GetDataLength(body.Length);
            BinaryPrimitives.WriteUInt64BigEndian(target[offset..], _ids[i]);
            offset += sizeof(ulong);
            var contentOffset = offset;
            BinaryPrimitives.WriteUInt32BigEndian(target[offset..], (uint)dataLength);
            offset += sizeof(uint);
            offset += AmqpMessage.WriteData(target[offset..], body);
            _copies?.Add(_ids[i], target[contentOffset..offset], PublishFrameLayout.PlainVersion);
        }

        writer.Advance(offset);
        if (writer.WrittenCount - baseOffset != _payloadLength)
        {
            throw new InvalidOperationException("The encoded segment length did not match the expected length.");
        }
    }
}
