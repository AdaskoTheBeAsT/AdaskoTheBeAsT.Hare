using System;
using System.Buffers.Binary;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>The positions in a publish frame: size, key, version, publisher id, message count, messages.</summary>
internal static class PublishFrameLayout
{
    public const ushort PlainVersion = 1;
    public const ushort FilterVersion = 2;

    /// <summary>Bytes in a publish frame after the 4-byte frame size prefix and before the first entry.</summary>
    public const int HeaderLength = 9;

    private const int FullHeaderLength = StreamFrameWriter.SizeFieldLength + HeaderLength;
    private const int KeyPosition = 4;
    private const int VersionPosition = 6;
    private const int PublisherIdPosition = 8;
    private const int CountPosition = 9;

    /// <summary>Gets the version for content that starts a new frame.</summary>
    public static ushort GetVersion<TContent>(TContent content)
        where TContent : struct, IPublishContent =>
        content.Supports(PlainVersion) ? PlainVersion : FilterVersion;

    /// <summary>Writes the part before the first message and returns the start of the frame.</summary>
    public static int Begin(
        PooledBufferWriter writer,
        byte publisherId,
        ushort version,
        int messageCount = 1)
    {
        var start = writer.WrittenCount;
        var header = writer.GetSpan(FullHeaderLength);
        BinaryPrimitives.WriteUInt16BigEndian(header[KeyPosition..], StreamCommandKey.Publish);
        BinaryPrimitives.WriteUInt16BigEndian(header[VersionPosition..], version);
        header[PublisherIdPosition] = publisherId;
        BinaryPrimitives.WriteInt32BigEndian(header[CountPosition..], messageCount);
        writer.Advance(FullHeaderLength);
        return start;
    }

    public static void End(
        PooledBufferWriter writer,
        int start,
        int maxFrameSize)
    {
        var size = GetSize(writer, start);
        if (size > maxFrameSize)
        {
            throw CreateFrameTooLargeException(size, maxFrameSize);
        }

        StreamFrameWriter.End(writer, start);
    }

    public static ArgumentException CreateFrameTooLargeException(
        long size,
        int maxFrameSize) =>
        new(
            string.Create(
                CultureInfo.InvariantCulture,
                $"The message needs a frame of {size} bytes, but the broker accepts at most {maxFrameSize}."));

    public static ushort ReadVersion(
        PooledBufferWriter writer,
        int start) =>
        BinaryPrimitives.ReadUInt16BigEndian(writer.GetWritten(start + VersionPosition, sizeof(ushort)));

    /// <summary>Tells whether <paramref name="length"/> more bytes fit into the frame.</summary>
    public static bool HasRoom(
        PooledBufferWriter writer,
        int start,
        long length,
        int maxFrameSize) =>
        GetSize(writer, start) + length <= maxFrameSize;

    /// <summary>
    /// Counts the messages that were just written behind the last one. Returns <see langword="false"/>, without a
    /// change, when the frame would become too large.
    /// </summary>
    public static bool TryExtend(
        PooledBufferWriter writer,
        int start,
        int maxFrameSize,
        uint addedCount = 1)
    {
        var size = GetSize(writer, start);
        if (size > maxFrameSize)
        {
            return false;
        }

        var header = writer.GetWritten(start, FullHeaderLength);
        var count = BinaryPrimitives.ReadUInt32BigEndian(header[CountPosition..]);
        BinaryPrimitives.WriteUInt32BigEndian(header[CountPosition..], count + addedCount);
        BinaryPrimitives.WriteUInt32BigEndian(header, (uint)size);
        return true;
    }

    private static int GetSize(
        PooledBufferWriter writer,
        int start) =>
        writer.WrittenCount - start - StreamFrameWriter.SizeFieldLength;
}
