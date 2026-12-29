using System.Collections.Generic;
using System.IO.Hashing;
using System.Linq;
using System.Text;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Builds chunks as the stream storage of the broker writes them. All fields can be made wrong.</summary>
internal sealed record TestChunk
{
    /// <summary>The position of the first offset in the bytes of a chunk.</summary>
    public const int OffsetPosition = 24;

    public byte Magic { get; init; } = 0x50;

    public byte Type { get; init; }

    public ushort Entries { get; init; }

    public uint Records { get; init; }

    public long Timestamp { get; init; } = 1_700_000_000_000;

    public ulong FirstOffset { get; init; }

    public uint? Checksum { get; init; }

    public uint? DataLength { get; init; }

    public byte FilterSize { get; init; }

    /// <summary>Gets the bytes between the header and the data.</summary>
    public byte[] Filter { get; init; } = [];

    public byte[] Data { get; init; } = [];

    /// <summary>Creates a correct chunk with one entry for each text.</summary>
    public static TestChunk Of(
        ulong firstOffset,
        params string[] texts) =>
        OfEntries(firstOffset, texts.Length, [.. texts.Select(text => Entry(Message(text)))]);

    public static TestChunk OfEntries(
        ulong firstOffset,
        int records,
        params byte[][] entries) =>
        new()
        {
            FirstOffset = firstOffset,
            Entries = (ushort)entries.Length,
            Records = (uint)records,
            Data = [.. entries.SelectMany(entry => entry)],
        };

    /// <summary>An AMQP 1.0 message with one short data section.</summary>
    public static byte[] Message(string text)
    {
        var body = Encoding.UTF8.GetBytes(text);
        return new WireWriter().Bytes([0x00, 0x53, 0x75, 0xa0]).U8((byte)body.Length).Bytes(body).ToArray();
    }

    public static byte[] Entry(byte[] message) => new WireWriter().U32((uint)message.Length).Bytes(message).ToArray();

    public static byte[] Join(IEnumerable<string> texts) => [.. texts.SelectMany(text => Entry(Message(text)))];

    public static byte[] Batch(
        int compression,
        int count,
        uint uncompressedLength,
        byte[] content) =>
        new WireWriter()
            .U8((byte)(0x80 | (compression << 4)))
            .U16((ushort)count)
            .U32(uncompressedLength)
            .U32((uint)content.Length)
            .Bytes(content)
            .ToArray();

    public byte[] ToArray() =>
        new WireWriter()
            .U8(Magic)
            .U8(Type)
            .U16(Entries)
            .U32(Records)
            .U64((ulong)Timestamp)
            .U64(1)
            .U64(FirstOffset)
            .U32(Checksum ?? Crc32.HashToUInt32(Data))
            .U32(DataLength ?? (uint)Data.Length)
            .U32(0)
            .U8(FilterSize)
            .Bytes([0, 0, 0])
            .Bytes(Filter)
            .Bytes(Data)
            .ToArray();
}
