using System;
using System.Buffers.Binary;
using System.IO;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Raw Snappy block compression and decompression per the Snappy format specification.</summary>
internal static class SnappyBlockCodec
{
    public const int MaxBlockLength = 65536;
    public const int HashTableSize = 4096;

    private const uint HashMultiplier = 0x1e35a7bdU;
    private const int HashShift = 20;
    private const int MinMatch = 4;
    private const int MaxCopyLength = 64;
    private const int MaxShortCopyOffset = 2047;
    private const int MaxShortCopyLength = 11;

    public static int GetMaxCompressedLength(int sourceLength) => 32 + sourceLength + (sourceLength / 6);

    public static int Compress(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        Span<ushort> hashTable)
    {
        var outPos = 0;
        WriteVarint((uint)source.Length, destination, ref outPos);
        if (source.IsEmpty)
        {
            return outPos;
        }

        if (source.Length < MinMatch)
        {
            WriteLiteral(source, destination, ref outPos);
            return outPos;
        }

        hashTable.Clear();
        CompressBody(source, destination, hashTable, ref outPos);
        return outPos;
    }

    public static int Decompress(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        int maxUncompressedLength)
    {
        var inPos = 0;
        var expectedLength = ReadVarint(source, ref inPos);
        if (expectedLength > (uint)maxUncompressedLength
            || expectedLength > (uint)destination.Length)
        {
            throw new InvalidDataException("The Snappy block is longer than declared or exceeds the chunk limit.");
        }

        var output = destination[..(int)expectedLength];
        var outPos = 0;
        while (inPos < source.Length)
        {
            var tag = source[inPos++];
            if ((tag & 0x03) == 0)
            {
                DecodeLiteral(source, tag, output, ref inPos, ref outPos);
            }
            else
            {
                DecodeCopy(source, tag, output, ref inPos, ref outPos);
            }
        }

        if (outPos != (int)expectedLength)
        {
            throw new InvalidDataException("The Snappy block decoded fewer bytes than declared.");
        }

        return outPos;
    }

    private static void CompressBody(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        Span<ushort> hashTable,
        ref int outPos)
    {
        var anchor = 0;
        var pos = 0;
        var limit = source.Length - MinMatch;
        while (pos <= limit)
        {
            var hash = Hash4(source, pos);
            var slot = hashTable[hash];
            hashTable[hash] = (ushort)(pos + 1);
            if (slot == 0
                || !Matches4(source, slot - 1, pos))
            {
                pos++;
                continue;
            }

            if (pos > anchor)
            {
                WriteLiteral(source[anchor..pos], destination, ref outPos);
            }

            var candidate = slot - 1;
            var matchLength = MeasureMatch(source, candidate, pos);
            WriteCopy(pos - candidate, matchLength, destination, ref outPos);
            pos += matchLength;
            anchor = pos;
            if (pos <= limit)
            {
                var previous = pos - 1;
                hashTable[Hash4(source, previous)] = (ushort)(previous + 1);
            }
        }

        if (anchor < source.Length)
        {
            WriteLiteral(source[anchor..], destination, ref outPos);
        }
    }

    private static int Hash4(
        ReadOnlySpan<byte> source,
        int position) =>
        (int)((BinaryPrimitives.ReadUInt32LittleEndian(source[position..]) * HashMultiplier) >> HashShift);

    private static bool Matches4(
        ReadOnlySpan<byte> source,
        int left,
        int right) =>
        BinaryPrimitives.ReadUInt32LittleEndian(source[left..])
        == BinaryPrimitives.ReadUInt32LittleEndian(source[right..]);

    private static int MeasureMatch(
        ReadOnlySpan<byte> source,
        int candidate,
        int position)
    {
        var matched = MinMatch;
        while (position + matched < source.Length
               && source[candidate + matched] == source[position + matched])
        {
            matched++;
        }

        return matched;
    }

    private static void WriteVarint(
        uint value,
        Span<byte> destination,
        ref int outPos)
    {
        while (value >= 0x80)
        {
            destination[outPos++] = (byte)((value & 0x7F) | 0x80);
            value >>= 7;
        }

        destination[outPos++] = (byte)value;
    }

    private static uint ReadVarint(
        ReadOnlySpan<byte> source,
        ref int inPos)
    {
        uint result = 0;
        var shift = 0;
        while (true)
        {
            if (inPos >= source.Length)
            {
                throw new InvalidDataException("The Snappy block ended in the middle of the uncompressed length.");
            }

            var current = source[inPos++];
            if (shift == 28
                && current >= 0x10)
            {
                throw new InvalidDataException("The Snappy uncompressed length overflows 32 bits.");
            }

            result |= (uint)(current & 0x7F) << shift;
            if ((current & 0x80) == 0)
            {
                return result;
            }

            shift += 7;
        }
    }

    private static void WriteLiteral(
        ReadOnlySpan<byte> literal,
        Span<byte> destination,
        ref int outPos)
    {
        var n = literal.Length - 1;
        if (n < 60)
        {
            destination[outPos++] = (byte)(n << 2);
        }
        else if (n <= 0xFF)
        {
            destination[outPos++] = 60 << 2;
            destination[outPos++] = (byte)n;
        }
        else if (n <= 0xFFFF)
        {
            destination[outPos++] = 61 << 2;
            BinaryPrimitives.WriteUInt16LittleEndian(destination[outPos..], (ushort)n);
            outPos += 2;
        }
        else
        {
            destination[outPos++] = 62 << 2;
            destination[outPos++] = (byte)n;
            destination[outPos++] = (byte)(n >> 8);
            destination[outPos++] = (byte)(n >> 16);
        }

        literal.CopyTo(destination[outPos..]);
        outPos += literal.Length;
    }

    private static void WriteCopy(
        int offset,
        int length,
        Span<byte> destination,
        ref int outPos)
    {
        while (length > 0)
        {
            var chunk = Math.Min(length, MaxCopyLength);
            if (offset <= MaxShortCopyOffset
                && chunk is >= MinMatch and <= MaxShortCopyLength)
            {
                destination[outPos++] = (byte)(0x01 | ((chunk - MinMatch) << 2) | ((offset >> 8) << 5));
                destination[outPos++] = (byte)offset;
            }
            else
            {
                destination[outPos++] = (byte)(0x02 | ((chunk - 1) << 2));
                BinaryPrimitives.WriteUInt16LittleEndian(destination[outPos..], (ushort)offset);
                outPos += 2;
            }

            length -= chunk;
        }
    }

    private static void DecodeLiteral(
        ReadOnlySpan<byte> source,
        byte tag,
        Span<byte> output,
        ref int inPos,
        ref int outPos)
    {
        var code = tag >> 2;
        uint rawLength;
        if (code < 60)
        {
            rawLength = (uint)code;
        }
        else
        {
            var extraBytes = code - 59;
            if (source.Length - inPos < extraBytes)
            {
                throw new InvalidDataException("The Snappy block ended in the middle of a literal length.");
            }

            rawLength = 0;
            for (var i = 0; i < extraBytes; i++)
            {
                rawLength |= (uint)source[inPos++] << (i * 8);
            }
        }

        if (rawLength == uint.MaxValue)
        {
            throw new InvalidDataException("The Snappy literal length overflows 32 bits.");
        }

        var length = rawLength + 1;
        if (length > (uint)(source.Length - inPos)
            || length > (uint)(output.Length - outPos))
        {
            throw new InvalidDataException("The Snappy literal extends past the end of the block.");
        }

        source.Slice(inPos, (int)length).CopyTo(output.Slice(outPos, (int)length));
        inPos += (int)length;
        outPos += (int)length;
    }

    private static void DecodeCopy(
        ReadOnlySpan<byte> source,
        byte tag,
        Span<byte> output,
        ref int inPos,
        ref int outPos)
    {
        uint offset;
        int length;
        switch (tag & 0x03)
        {
            case 1:
                if (inPos >= source.Length)
                {
                    throw new InvalidDataException("The Snappy block ended in the middle of a 1-byte copy offset.");
                }

                length = ((tag >> 2) & 0x07) + MinMatch;
                offset = (uint)(((tag & 0xE0) << 3) | source[inPos++]);
                break;

            case 2:
                if (source.Length - inPos < 2)
                {
                    throw new InvalidDataException("The Snappy block ended in the middle of a 2-byte copy offset.");
                }

                length = (tag >> 2) + 1;
                offset = BinaryPrimitives.ReadUInt16LittleEndian(source[inPos..]);
                inPos += 2;
                break;

            default:
                if (source.Length - inPos < 4)
                {
                    throw new InvalidDataException("The Snappy block ended in the middle of a 4-byte copy offset.");
                }

                length = (tag >> 2) + 1;
                offset = BinaryPrimitives.ReadUInt32LittleEndian(source[inPos..]);
                inPos += 4;
                break;
        }

        if (offset == 0
            || offset > (uint)outPos
            || length > output.Length - outPos)
        {
            throw new InvalidDataException("The Snappy copy operation references invalid data.");
        }

        CopyFromHistory(output, outPos - (int)offset, outPos, length);
        outPos += length;
    }

    private static void CopyFromHistory(
        Span<byte> output,
        int sourceOffset,
        int destinationOffset,
        int length)
    {
        var distance = destinationOffset - sourceOffset;
        if (distance >= length)
        {
            output.Slice(sourceOffset, length).CopyTo(output.Slice(destinationOffset, length));
            return;
        }

        for (var i = 0; i < length; i++)
        {
            output[destinationOffset + i] = output[sourceOffset + i];
        }
    }
}
