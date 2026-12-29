using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>A publish command. Unsent commands of the same producer are merged into one frame.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct PublishFrame<TContent> : ICoalescingFrame
    where TContent : struct, IPublishContent
{
    private readonly PublisherLink _link;
    private readonly ulong _publishingId;
    private readonly TContent _content;
    private readonly UnconfirmedMessages? _copies;

    /// <summary>Creates the command for one entry.</summary>
    /// <param name="link">The producer on the current connection.</param>
    /// <param name="publishingId">The number of the entry.</param>
    /// <param name="content">The entry.</param>
    /// <param name="copies">Where to keep the encoded entry when it was written.</param>
    public PublishFrame(
        PublisherLink link,
        ulong publishingId,
        TContent content,
        UnconfirmedMessages? copies = null)
    {
        _link = link;
        _publishingId = publishingId;
        _content = content;
        _copies = copies;
    }

    public object Source => _link;

    public void Write(PooledBufferWriter writer)
    {
        var version = PublishFrameLayout.GetVersion(_content);
        var start = PublishFrameLayout.Begin(writer, _link.Id, version);
        var contentStart = _content.WriteEntry(writer, _publishingId, version);
        PublishFrameLayout.End(writer, start, _link.Connection.MaxFrameSize);
        KeepCopy(writer, contentStart, version);
    }

    public bool TryAppend(
        PooledBufferWriter writer,
        int frameStart)
    {
        var version = PublishFrameLayout.ReadVersion(writer, frameStart);
        var maxFrameSize = _link.Connection.MaxFrameSize;
        if (!_content.Supports(version)
            || !PublishFrameLayout.HasRoom(
                writer,
                frameStart,
                sizeof(ulong) + _content.GetMinimumLength(),
                maxFrameSize))
        {
            return false;
        }

        var length = writer.WrittenCount;
        var contentStart = _content.WriteEntry(writer, _publishingId, version);
        if (PublishFrameLayout.TryExtend(writer, frameStart, maxFrameSize))
        {
            KeepCopy(writer, contentStart, version);
            return true;
        }

        writer.Truncate(length);
        return false;
    }

    private void KeepCopy(
        PooledBufferWriter writer,
        int contentStart,
        ushort version) =>
        _copies?.Add(_publishingId, writer.WrittenSpan[contentStart..], version);
}
