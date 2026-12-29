using System;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Hash-chain match finder over a 64 KiB sliding window for LZ4 HC compression.</summary>
[StructLayout(LayoutKind.Auto)]
internal ref struct Lz4HcMatcher
{
    private const uint HashMultiplier = 2654435761U;
    private const int HashShift = 17;
    private const int WindowMask = Lz4HcBlockCodec.WindowSize - 1;

    private readonly ReadOnlySpan<byte> _source;
    private readonly Span<int> _hashTable;
    private readonly Span<ushort> _chainTable;
    private readonly int _matchLimit;
    private readonly int _maxAttempts;
    private int _nextToInsert;

    public Lz4HcMatcher(
        ReadOnlySpan<byte> source,
        Span<int> hashTable,
        Span<ushort> chainTable,
        int matchLimit,
        int maxAttempts)
    {
        _source = source;
        _hashTable = hashTable;
        _chainTable = chainTable;
        _matchLimit = matchLimit;
        _maxAttempts = maxAttempts;
        _nextToInsert = 0;
        _hashTable.Clear();
    }

    public bool TryFindBestMatch(
        int position,
        int minLength,
        out int matchOffset,
        out int matchLength)
    {
        InsertUpTo(position);
        var candidate = InsertCurrent(position);
        var maxPossible = _matchLimit - position;
        if (minLength > maxPossible)
        {
            matchOffset = 0;
            matchLength = 0;
            return false;
        }

        return SearchChain(position, candidate, minLength, maxPossible, out matchOffset, out matchLength);
    }

    private static int Hash4(
        ReadOnlySpan<byte> source,
        int position) =>
        (int)((BinaryPrimitives.ReadUInt32LittleEndian(source[position..]) * HashMultiplier) >> HashShift);

    private void InsertUpTo(int targetPosition)
    {
        while (_nextToInsert < targetPosition)
        {
            var hash = Hash4(_source, _nextToInsert);
            var previous = _hashTable[hash] - 1;
            _hashTable[hash] = _nextToInsert + 1;
            var delta = previous >= 0 && _nextToInsert - previous <= Lz4BlockCodec.MaxOffset
                ? _nextToInsert - previous
                : 0;
            _chainTable[_nextToInsert & WindowMask] = (ushort)delta;
            _nextToInsert++;
        }
    }

    private int InsertCurrent(int position)
    {
        var hash = Hash4(_source, position);
        var candidate = _hashTable[hash] - 1;
        if (_nextToInsert == position)
        {
            _hashTable[hash] = position + 1;
            var delta = candidate >= 0 && position - candidate <= Lz4BlockCodec.MaxOffset
                ? position - candidate
                : 0;
            _chainTable[position & WindowMask] = (ushort)delta;
            _nextToInsert = position + 1;
        }

        return candidate;
    }

    private readonly bool SearchChain(
        int position,
        int candidate,
        int minLength,
        int maxPossible,
        out int matchOffset,
        out int matchLength)
    {
        var lowLimit = Math.Max(0, position - Lz4BlockCodec.MaxOffset);
        var bestLength = minLength - 1;
        var bestOffset = 0;
        var remaining = _maxAttempts;
        while (candidate >= lowLimit
               && remaining > 0)
        {
            remaining--;
            if (CouldImproveMatch(candidate, position, bestLength))
            {
                var length = Lz4BlockCodec.MeasureMatch(_source, candidate, position, _matchLimit);
                if (length > bestLength)
                {
                    bestLength = length;
                    bestOffset = position - candidate;
                    if (bestLength >= maxPossible)
                    {
                        break;
                    }
                }
            }

            var step = _chainTable[candidate & WindowMask];
            if (step == 0)
            {
                break;
            }

            candidate -= step;
        }

        if (bestOffset > 0)
        {
            matchOffset = bestOffset;
            matchLength = bestLength;
            return true;
        }

        matchOffset = 0;
        matchLength = 0;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private readonly bool CouldImproveMatch(
        int candidate,
        int position,
        int bestLength) =>
        (bestLength < Lz4BlockCodec.MinMatch || _source[candidate + bestLength] == _source[position + bestLength])
        && Lz4BlockCodec.Matches4(_source, candidate, position);
}
