using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Snappy framed compression (<c>application/x-snappy-framed</c>), interoperable with RabbitMQ stream clients.</summary>
public sealed class SnappyCompressionCodec : ICompressionCodec
{
    private const byte CompressedChunk = 0x00;
    private const byte UncompressedChunk = 0x01;
    private const byte FirstSkippableChunk = 0x80;
    private const byte StreamIdentifierChunk = 0xFF;
    private const int ChunkHeaderLength = 4;
    private const int ChecksumLength = 4;

    public StreamCompression Compression => StreamCompression.Snappy;

    private static ReadOnlySpan<byte> StreamIdentifier =>
    [
        0xFF, 0x06, 0x00, 0x00, 0x73, 0x4E, 0x61, 0x50, 0x70, 0x59,
    ];

    public void Compress(
        ReadOnlyMemory<byte> source,
        IBufferWriter<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(destination);
        destination.Write(StreamIdentifier);
        if (source.IsEmpty)
        {
            return;
        }

        var input = source.Span;
        var maxChunkInput = Math.Min(input.Length, SnappyBlockCodec.MaxBlockLength);
        var tempBuffer = ArrayPool<byte>.Shared.Rent(SnappyBlockCodec.GetMaxCompressedLength(maxChunkInput));
        var hashTable = ArrayPool<ushort>.Shared.Rent(SnappyBlockCodec.HashTableSize);
        try
        {
            var tableSpan = hashTable.AsSpan(0, SnappyBlockCodec.HashTableSize);
            var offset = 0;
            while (offset < input.Length)
            {
                var chunkLength = Math.Min(SnappyBlockCodec.MaxBlockLength, input.Length - offset);
                WriteChunk(input.Slice(offset, chunkLength), tempBuffer, tableSpan, destination);
                offset += chunkLength;
            }
        }
        finally
        {
            ArrayPool<ushort>.Shared.Return(hashTable);
            ArrayPool<byte>.Shared.Return(tempBuffer);
        }
    }

    public int Decompress(
        ReadOnlyMemory<byte> source,
        Memory<byte> destination)
    {
        var input = source.Span;
        if (input.Length < StreamIdentifier.Length
            || !input[..StreamIdentifier.Length].SequenceEqual(StreamIdentifier))
        {
            throw new InvalidDataException("The Snappy stream is missing the framing identifier.");
        }

        var output = destination.Span;
        var inPos = StreamIdentifier.Length;
        var outPos = 0;
        while (inPos < input.Length)
        {
            ReadChunkHeader(input, ref inPos, out var chunkType, out var payload);
            outPos += DecodeChunk(chunkType, payload, output[outPos..]);
        }

        return outPos;
    }

    private static void WriteChunk(
        ReadOnlySpan<byte> chunk,
        byte[] tempBuffer,
        Span<ushort> hashTable,
        IBufferWriter<byte> destination)
    {
        var maskedCrc = Crc32C.Mask(Crc32C.Hash(chunk));
        var compressedLength = SnappyBlockCodec.Compress(chunk, tempBuffer, hashTable);
        var useCompressed = compressedLength < chunk.Length;
        var payload = useCompressed ? tempBuffer.AsSpan(0, compressedLength) : chunk;
        var chunkLength = ChecksumLength + payload.Length;
        var target = destination.GetSpan(ChunkHeaderLength + chunkLength);
        target[0] = useCompressed ? CompressedChunk : UncompressedChunk;
        target[1] = (byte)chunkLength;
        target[2] = (byte)(chunkLength >> 8);
        target[3] = (byte)(chunkLength >> 16);
        BinaryPrimitives.WriteUInt32LittleEndian(target[ChunkHeaderLength..], maskedCrc);
        payload.CopyTo(target[(ChunkHeaderLength + ChecksumLength)..]);
        destination.Advance(ChunkHeaderLength + chunkLength);
    }

    private static void ReadChunkHeader(
        ReadOnlySpan<byte> input,
        ref int inPos,
        out byte chunkType,
        out ReadOnlySpan<byte> payload)
    {
        if (input.Length - inPos < ChunkHeaderLength)
        {
            throw new InvalidDataException("The Snappy stream ended in the middle of a chunk header.");
        }

        chunkType = input[inPos];
        var chunkLength = input[inPos + 1]
                          | (input[inPos + 2] << 8)
                          | (input[inPos + 3] << 16);
        inPos += ChunkHeaderLength;
        if (chunkLength > input.Length - inPos)
        {
            throw new InvalidDataException("The Snappy stream ended in the middle of a chunk.");
        }

        payload = input.Slice(inPos, chunkLength);
        inPos += chunkLength;
    }

    private static int DecodeChunk(
        byte chunkType,
        ReadOnlySpan<byte> payload,
        Span<byte> output)
    {
        if (chunkType == CompressedChunk)
        {
            return DecodeCompressedChunk(payload, output);
        }

        if (chunkType == UncompressedChunk)
        {
            return DecodeUncompressedChunk(payload, output);
        }

        if (chunkType == StreamIdentifierChunk)
        {
            if (!payload.SequenceEqual(StreamIdentifier[ChunkHeaderLength..]))
            {
                throw new InvalidDataException("The Snappy stream contains an invalid stream identifier chunk.");
            }

            return 0;
        }

        if (chunkType >= FirstSkippableChunk)
        {
            return 0;
        }

        throw new InvalidDataException("The Snappy stream contains an unsupported unskippable chunk.");
    }

    private static int DecodeCompressedChunk(
        ReadOnlySpan<byte> payload,
        Span<byte> output)
    {
        if (payload.Length < ChecksumLength)
        {
            throw new InvalidDataException("The Snappy compressed chunk is missing its checksum.");
        }

        var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(payload);
        var written = SnappyBlockCodec.Decompress(payload[ChecksumLength..], output, SnappyBlockCodec.MaxBlockLength);
        VerifyChecksum(output[..written], expectedCrc);
        return written;
    }

    private static int DecodeUncompressedChunk(
        ReadOnlySpan<byte> payload,
        Span<byte> output)
    {
        if (payload.Length < ChecksumLength)
        {
            throw new InvalidDataException("The Snappy uncompressed chunk is missing its checksum.");
        }

        var dataLength = payload.Length - ChecksumLength;
        if (dataLength > SnappyBlockCodec.MaxBlockLength
            || dataLength > output.Length)
        {
            throw new InvalidDataException("The Snappy uncompressed chunk exceeds the declared or maximum size.");
        }

        var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(payload);
        var data = payload[ChecksumLength..];
        VerifyChecksum(data, expectedCrc);
        data.CopyTo(output);
        return dataLength;
    }

    private static void VerifyChecksum(
        ReadOnlySpan<byte> uncompressed,
        uint expectedMaskedCrc)
    {
        if (Crc32C.Mask(Crc32C.Hash(uncompressed)) != expectedMaskedCrc)
        {
            throw new InvalidDataException("The Snappy chunk checksum does not match.");
        }
    }
}
