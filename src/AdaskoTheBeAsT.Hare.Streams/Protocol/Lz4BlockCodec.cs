using System;
using System.Buffers.Binary;
using System.IO;
using System.Numerics;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Raw LZ4 block compression and decompression per the LZ4 block format specification.</summary>
internal static class Lz4BlockCodec
{
    public const int HashTableSize = 4096;
    public const int MinMatch = 4;
    public const int LastLiterals = 5;
    public const int MfLimit = 12;
    public const int MaxOffset = 65535;

    private const uint HashMultiplier = 2654435761U;
    private const int HashShift = 20;
    private const int RunMask = 0x0F;

    public static bool TryCompress(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        Span<int> hashTable,
        out int written)
    {
        written = 0;
        if (source.Length < MfLimit + 1
            || destination.IsEmpty)
        {
            return false;
        }

        hashTable.Clear();
        var matchLimit = source.Length - LastLiterals;
        var searchLimit = source.Length - MfLimit;
        var anchor = 0;
        var outPos = 0;
        hashTable[Hash4(source, 0)] = 1;
        var pos = 1;
        while (pos <= searchLimit)
        {
            var hash = Hash4(source, pos);
            var slot = hashTable[hash];
            hashTable[hash] = pos + 1;
            if (slot == 0)
            {
                pos++;
                continue;
            }

            var candidate = slot - 1;
            var offset = pos - candidate;
            if (offset > MaxOffset
                || !Matches4(source, candidate, pos))
            {
                pos++;
                continue;
            }

            var matchLength = MeasureMatch(source, candidate, pos, matchLimit);
            if (!TryWriteSequence(source[anchor..pos], offset, matchLength, destination, ref outPos))
            {
                return false;
            }

            pos += matchLength;
            anchor = pos;
            if (pos <= searchLimit)
            {
                var previous = pos - 2;
                hashTable[Hash4(source, previous)] = previous + 1;
            }
        }

        if (!TryWriteLastLiterals(source[anchor..], destination, ref outPos)
            || outPos >= source.Length)
        {
            return false;
        }

        written = outPos;
        return true;
    }

    public static int Decompress(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        int outputOffset,
        int windowStart,
        int maxBlockOutput)
    {
        if (source.IsEmpty)
        {
            throw new InvalidDataException("The LZ4 compressed block is empty.");
        }

        var inPos = 0;
        var outPos = outputOffset;
        var maxOutPos = outputOffset + Math.Min(maxBlockOutput, destination.Length - outputOffset);
        while (inPos < source.Length)
        {
            var token = source[inPos++];
            var literalLength = ReadLength(source, ref inPos, token >> 4, maxOutPos - outPos);
            if (literalLength > source.Length - inPos
                || literalLength > maxOutPos - outPos)
            {
                throw new InvalidDataException("The LZ4 literal extends past the end of the block.");
            }

            source.Slice(inPos, literalLength).CopyTo(destination.Slice(outPos, literalLength));
            inPos += literalLength;
            outPos += literalLength;
            if (inPos == source.Length)
            {
                return outPos - outputOffset;
            }

            DecodeMatch(source, destination, token, windowStart, maxOutPos, ref inPos, ref outPos);
            if (inPos == source.Length)
            {
                throw new InvalidDataException("The LZ4 block ended without a trailing literal sequence.");
            }
        }

        return outPos - outputOffset;
    }

    public static bool Matches4(
        ReadOnlySpan<byte> source,
        int left,
        int right) =>
        BinaryPrimitives.ReadUInt32LittleEndian(source[left..])
        == BinaryPrimitives.ReadUInt32LittleEndian(source[right..]);

    public static int MeasureMatch(
        ReadOnlySpan<byte> source,
        int candidate,
        int position,
        int matchLimit)
    {
        var matched = MinMatch;
        while (position + matched + sizeof(ulong) <= matchLimit)
        {
            var diff = BinaryPrimitives.ReadUInt64LittleEndian(source[(candidate + matched)..])
                       ^ BinaryPrimitives.ReadUInt64LittleEndian(source[(position + matched)..]);
            if (diff != 0)
            {
                return matched + (BitOperations.TrailingZeroCount(diff) >> 3);
            }

            matched += sizeof(ulong);
        }

        while (position + matched < matchLimit
               && source[candidate + matched] == source[position + matched])
        {
            matched++;
        }

        return matched;
    }

    public static bool TryWriteSequence(
        ReadOnlySpan<byte> literals,
        int offset,
        int matchLength,
        Span<byte> destination,
        ref int outPos)
    {
        var literalLength = literals.Length;
        var matchCode = matchLength - MinMatch;
        var needed = 1
                     + ExtraLengthBytes(literalLength)
                     + literalLength
                     + sizeof(ushort)
                     + ExtraLengthBytes(matchCode);
        if (needed > destination.Length - outPos)
        {
            return false;
        }

        var token = (byte)((Math.Min(literalLength, RunMask) << 4) | Math.Min(matchCode, RunMask));
        destination[outPos++] = token;
        if (literalLength >= RunMask)
        {
            WriteExtraLength(literalLength - RunMask, destination, ref outPos);
        }

        literals.CopyTo(destination[outPos..]);
        outPos += literalLength;
        BinaryPrimitives.WriteUInt16LittleEndian(destination[outPos..], (ushort)offset);
        outPos += sizeof(ushort);
        if (matchCode >= RunMask)
        {
            WriteExtraLength(matchCode - RunMask, destination, ref outPos);
        }

        return true;
    }

    public static bool TryWriteLastLiterals(
        ReadOnlySpan<byte> literals,
        Span<byte> destination,
        ref int outPos)
    {
        var literalLength = literals.Length;
        var needed = 1 + ExtraLengthBytes(literalLength) + literalLength;
        if (needed > destination.Length - outPos)
        {
            return false;
        }

        destination[outPos++] = (byte)(Math.Min(literalLength, RunMask) << 4);
        if (literalLength >= RunMask)
        {
            WriteExtraLength(literalLength - RunMask, destination, ref outPos);
        }

        literals.CopyTo(destination[outPos..]);
        outPos += literalLength;
        return true;
    }

    public static int ExtraLengthBytes(int length) => length >= RunMask ? ((length - RunMask) / byte.MaxValue) + 1 : 0;

    private static int Hash4(
        ReadOnlySpan<byte> source,
        int position) =>
        (int)((BinaryPrimitives.ReadUInt32LittleEndian(source[position..]) * HashMultiplier) >> HashShift);

    private static void WriteExtraLength(
        int remaining,
        Span<byte> destination,
        ref int outPos)
    {
        while (remaining >= byte.MaxValue)
        {
            destination[outPos++] = byte.MaxValue;
            remaining -= byte.MaxValue;
        }

        destination[outPos++] = (byte)remaining;
    }

    private static void DecodeMatch(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        byte token,
        int windowStart,
        int maxOutPos,
        ref int inPos,
        ref int outPos)
    {
        if (source.Length - inPos < sizeof(ushort))
        {
            throw new InvalidDataException("The LZ4 block ended in the middle of a match offset.");
        }

        var offset = BinaryPrimitives.ReadUInt16LittleEndian(source[inPos..]);
        inPos += sizeof(ushort);
        if (offset == 0
            || offset > outPos - windowStart)
        {
            throw new InvalidDataException("The LZ4 block contains an invalid match offset.");
        }

        var matchCode = ReadLength(source, ref inPos, token & RunMask, maxOutPos - outPos - MinMatch);
        var matchLength = matchCode + MinMatch;
        if (matchLength > maxOutPos - outPos)
        {
            throw new InvalidDataException("The LZ4 match extends past the declared size.");
        }

        CopyFromHistory(destination, outPos - offset, outPos, matchLength);
        outPos += matchLength;
    }

    private static int ReadLength(
        ReadOnlySpan<byte> source,
        ref int inPos,
        int initial,
        int maxAllowed)
    {
        if (initial > maxAllowed)
        {
            throw new InvalidDataException("The LZ4 block output exceeds the declared size.");
        }

        if (initial < RunMask)
        {
            return initial;
        }

        var length = initial;
        while (true)
        {
            if (inPos >= source.Length)
            {
                throw new InvalidDataException("The LZ4 block ended in the middle of a length field.");
            }

            var extra = source[inPos++];
            if (extra > maxAllowed - length)
            {
                throw new InvalidDataException("The LZ4 block output exceeds the declared size.");
            }

            length += extra;
            if (extra < byte.MaxValue)
            {
                return length;
            }
        }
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
