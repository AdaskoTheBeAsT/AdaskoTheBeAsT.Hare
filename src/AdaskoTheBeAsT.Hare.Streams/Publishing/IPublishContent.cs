using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>What follows the publishing id in a publish frame.</summary>
internal interface IPublishContent
{
    /// <summary>Tells whether the content can be part of a frame with this version. Only version 2 has filters.</summary>
    bool Supports(ushort version);

    /// <summary>
    /// Gets a length that the encoded content has at least. It is cheap, so a frame without room can be recognized
    /// before a large entry was copied into it.
    /// </summary>
    long GetMinimumLength();

    void Write(
        PooledBufferWriter writer,
        ushort version);

    /// <summary>
    /// Writes the publishing id and the encoded content, returning the byte offset where the content starts.
    /// </summary>
    int WriteEntry(
        PooledBufferWriter writer,
        ulong publishingId,
        ushort version);
}
