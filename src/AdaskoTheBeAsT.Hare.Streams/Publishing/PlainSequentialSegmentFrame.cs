using System;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>
/// A contiguous slice of plain-body messages with sequential publishing ids that fits into one publish frame, written
/// under a single output lock and coalesced into an existing unsent frame when possible.
/// </summary>
[StructLayout(LayoutKind.Auto)]
internal readonly ref struct PlainSequentialSegmentFrame<TBatch> : ICoalescingFrame
    where TBatch : struct, IMessageBatch
{
    private readonly PublisherLink _link;
    private readonly TBatch _batch;
    private readonly int _start;
    private readonly int _count;
    private readonly ulong _firstId;
    private readonly int _payloadLength;
    private readonly UnconfirmedMessages? _copies;

    public PlainSequentialSegmentFrame(
        PublisherLink link,
        TBatch batch,
        int start,
        int count,
        ulong firstId,
        int payloadLength,
        UnconfirmedMessages? copies)
    {
        _link = link;
        _batch = batch;
        _start = start;
        _count = count;
        _firstId = firstId;
        _payloadLength = payloadLength;
        _copies = copies;
    }

    public object Source => _link;

    public void Write(PooledBufferWriter writer)
    {
        var start = PublishFrameLayout.Begin(writer, _link.Id, PublishFrameLayout.PlainVersion, _count);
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
        return PublishFrameLayout.TryExtend(writer, frameStart, maxFrameSize, (uint)_count);
    }

    private void WriteEntries(PooledBufferWriter writer)
    {
        var target = writer.GetSpan(_payloadLength);
        var written = _batch.WritePlainEntries(target, _start, _count, _firstId, _copies);
        writer.Advance(written);
        if (written != _payloadLength)
        {
            throw new InvalidOperationException("The encoded segment length did not match the expected length.");
        }
    }
}
