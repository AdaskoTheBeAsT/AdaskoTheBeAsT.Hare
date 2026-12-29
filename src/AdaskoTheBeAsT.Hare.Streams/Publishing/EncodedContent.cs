using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>Content that was encoded before: a compressed batch, or a message that is sent again.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct EncodedContent : IPublishContent
{
    private readonly ReadOnlyMemory<byte> _data;
    private readonly ushort _version;

    public EncodedContent(
        ReadOnlyMemory<byte> data,
        ushort version)
    {
        _data = data;
        _version = version;
    }

    public bool Supports(ushort version) => version == _version;

    public long GetMinimumLength() => _data.Length;

    public void Write(
        PooledBufferWriter writer,
        ushort version) =>
        writer.WriteBytes(_data.Span);

    public int WriteEntry(
        PooledBufferWriter writer,
        ulong publishingId,
        ushort version)
    {
        var data = _data.Span;
        var totalLength = sizeof(ulong) + data.Length;
        var contentStart = writer.WrittenCount + sizeof(ulong);
        var target = writer.GetSpan(totalLength);
        BinaryPrimitives.WriteUInt64BigEndian(target, publishingId);
        data.CopyTo(target[sizeof(ulong)..]);
        writer.Advance(totalLength);
        return contentStart;
    }
}
