using System;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>High-compression (LZ4 HC) block encoder producing standard LZ4 block format sequences.</summary>
internal static class Lz4HcBlockCodec
{
    public const int HashTableSize = 32768;
    public const int WindowSize = 65536;
    public const int OptimalBufferSize = OptimalWindow + MaxSufficientLength;

    private const int OptimalWindow = 4096;
    private const int MaxSufficientLength = 256;

    public static bool TryCompress(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        Span<int> hashTable,
        Span<ushort> chainTable,
        Span<Lz4OptimalNode> optimalNodes,
        Lz4CompressionLevel level,
        out int written)
    {
        written = 0;
        if (source.Length < Lz4BlockCodec.MfLimit + 1
            || destination.IsEmpty)
        {
            return false;
        }

        var matchLimit = source.Length - Lz4BlockCodec.LastLiterals;
        var matcher = new Lz4HcMatcher(source, hashTable, chainTable, matchLimit, GetMaxAttempts(level));
        return level >= Lz4CompressionLevel.Level10
            ? CompressOptimal(source, destination, ref matcher, optimalNodes, GetSufficientLength(level), out written)
            : CompressLazy(source, destination, ref matcher, out written);
    }

    private static int GetMaxAttempts(Lz4CompressionLevel level) =>
        level switch
        {
            Lz4CompressionLevel.Level3 => 8,
            Lz4CompressionLevel.Level4 => 16,
            Lz4CompressionLevel.Level5 => 32,
            Lz4CompressionLevel.Level6 => 64,
            Lz4CompressionLevel.Level7 => 128,
            Lz4CompressionLevel.Level8 => 256,
            Lz4CompressionLevel.Level9 => 512,
            Lz4CompressionLevel.Level10 => 512,
            Lz4CompressionLevel.Level11 => 1024,
            Lz4CompressionLevel.Level12 => 4096,
            _ => throw new ArgumentOutOfRangeException(
                nameof(level),
                level,
                "The LZ4 HC compression level is not supported."),
        };

    private static int GetSufficientLength(Lz4CompressionLevel level) =>
        level switch
        {
            Lz4CompressionLevel.Level10 => 64,
            Lz4CompressionLevel.Level11 => 128,
            Lz4CompressionLevel.Level12 => MaxSufficientLength,
            _ => throw new ArgumentOutOfRangeException(
                nameof(level),
                level,
                "The LZ4 optimal compression level is not supported."),
        };

    private static bool CompressLazy(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        ref Lz4HcMatcher matcher,
        out int written)
    {
        written = 0;
        var matchLimit = source.Length - Lz4BlockCodec.LastLiterals;
        var searchLimit = source.Length - Lz4BlockCodec.MfLimit;
        var anchor = 0;
        var outPos = 0;
        var pos = 0;

        while (pos <= searchLimit)
        {
            if (!matcher.TryFindBestMatch(pos, Lz4BlockCodec.MinMatch, out var offset1, out var length1))
            {
                pos++;
                continue;
            }

            if (!EvaluateLazyMatches(
                    source,
                    destination,
                    ref matcher,
                    matchLimit,
                    searchLimit,
                    ref anchor,
                    ref pos,
                    ref offset1,
                    ref length1,
                    ref outPos))
            {
                return false;
            }

            if (!Lz4BlockCodec.TryWriteSequence(source[anchor..pos], offset1, length1, destination, ref outPos))
            {
                return false;
            }

            pos += length1;
            anchor = pos;
        }

        return FinalizeBlock(source, anchor, destination, ref outPos, out written);
    }

#pragma warning disable S107 // Zero-allocation LZ4 HC inner loop passes spans and parser cursors by ref.
    private static bool EvaluateLazyMatches(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        ref Lz4HcMatcher matcher,
        int matchLimit,
        int searchLimit,
        ref int anchor,
        ref int pos,
        ref int offset1,
        ref int length1,
        ref int outPos)
#pragma warning restore S107
    {
        while (pos + length1 < matchLimit)
        {
            if (pos + 1 <= searchLimit
                && matcher.TryFindBestMatch(pos + 1, length1 + 1, out var offset2, out var length2))
            {
                pos++;
                offset1 = offset2;
                length1 = length2;
                continue;
            }

            if (pos + 2 <= searchLimit
                && matcher.TryFindBestMatch(pos + 2, length1 + 2, out offset2, out length2))
            {
                pos += 2;
                offset1 = offset2;
                length1 = length2;
                continue;
            }

            var tailPos = pos + length1 - 2;
            if (length1 >= Lz4BlockCodec.MinMatch + 2
                && tailPos <= searchLimit
                && matcher.TryFindBestMatch(tailPos, length1 + 1, out offset2, out length2))
            {
                if (!Lz4BlockCodec.TryWriteSequence(
                        source[anchor..pos],
                        offset1,
                        tailPos - pos,
                        destination,
                        ref outPos))
                {
                    return false;
                }

                anchor = tailPos;
                pos = tailPos;
                offset1 = offset2;
                length1 = length2;
                continue;
            }

            break;
        }

        return true;
    }

    private static bool CompressOptimal(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        ref Lz4HcMatcher matcher,
        Span<Lz4OptimalNode> opt,
        int sufficientLength,
        out int written)
    {
        written = 0;
        var searchLimit = source.Length - Lz4BlockCodec.MfLimit;
        var anchor = 0;
        var outPos = 0;
        var pos = 0;

        while (pos <= searchLimit)
        {
            if (!matcher.TryFindBestMatch(pos, Lz4BlockCodec.MinMatch, out var offset, out var length))
            {
                pos++;
                continue;
            }

            if (length >= sufficientLength)
            {
                if (!Lz4BlockCodec.TryWriteSequence(source[anchor..pos], offset, length, destination, ref outPos))
                {
                    return false;
                }

                pos += length;
                anchor = pos;
                continue;
            }

            if (!RunOptimalSegment(
                    source,
                    destination,
                    ref matcher,
                    opt,
                    searchLimit,
                    sufficientLength,
                    offset,
                    length,
                    ref anchor,
                    ref pos,
                    ref outPos))
            {
                return false;
            }
        }

        return FinalizeBlock(source, anchor, destination, ref outPos, out written);
    }

#pragma warning disable S107 // Zero-allocation LZ4 HC optimal parser passes spans and parser cursors by ref.
    private static bool RunOptimalSegment(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        ref Lz4HcMatcher matcher,
        Span<Lz4OptimalNode> opt,
        int searchLimit,
        int sufficientLength,
        int initialOffset,
        int initialLength,
        ref int anchor,
        ref int pos,
        ref int outPos)
#pragma warning restore S107
    {
        var basePos = pos;
        var initialLiterals = basePos - anchor;
        opt[0] = new Lz4OptimalNode
        {
            Price = initialLiterals + Lz4BlockCodec.ExtraLengthBytes(initialLiterals),
            LiteralLength = initialLiterals,
            MatchLength = 0,
            Offset = 0,
        };

        var initializedEnd = 0;
        RelaxMatch(opt, 0, initialOffset, initialLength, ref initializedEnd);
        RelaxLiteral(opt, 0, ref initializedEnd);
        var lastPos = initialLength;
        ExpandOptimalWindow(
            ref matcher,
            opt,
            basePos,
            searchLimit,
            sufficientLength,
            ref initializedEnd,
            ref lastPos,
            out var longMatchOffset,
            out var longMatchLength);

        if (!EmitOptimalSegment(source, destination, opt, basePos, lastPos, ref anchor, ref outPos))
        {
            return false;
        }

        if (longMatchLength > 0)
        {
            var matchStart = basePos + lastPos;
            if (!Lz4BlockCodec.TryWriteSequence(
                    source[anchor..matchStart],
                    longMatchOffset,
                    longMatchLength,
                    destination,
                    ref outPos))
            {
                return false;
            }

            anchor = matchStart + longMatchLength;
            pos = anchor;
            return true;
        }

        pos = basePos + lastPos;
        return true;
    }

#pragma warning disable S107 // Zero-allocation LZ4 HC optimal window expansion passes DP state by ref.
    private static void ExpandOptimalWindow(
        ref Lz4HcMatcher matcher,
        Span<Lz4OptimalNode> opt,
        int basePos,
        int searchLimit,
        int sufficientLength,
        ref int initializedEnd,
        ref int lastPos,
        out int longMatchOffset,
        out int longMatchLength)
#pragma warning restore S107
    {
        longMatchOffset = 0;
        longMatchLength = 0;
        var cur = 1;
        while (cur < lastPos
               && cur < OptimalWindow)
        {
            RelaxLiteral(opt, cur, ref initializedEnd);
            var absPos = basePos + cur;
            if (absPos <= searchLimit
                && matcher.TryFindBestMatch(absPos, Lz4BlockCodec.MinMatch, out var mOffset, out var mLength))
            {
                if (mLength >= sufficientLength)
                {
                    longMatchOffset = mOffset;
                    longMatchLength = mLength;
                    lastPos = cur;
                    return;
                }

                RelaxMatch(opt, cur, mOffset, mLength, ref initializedEnd);
                if (cur + mLength > lastPos)
                {
                    lastPos = cur + mLength;
                }
            }

            cur++;
        }
    }

#pragma warning disable CA1517 // Span element field Price is mutated in place via ref indexer.
    private static void EnsureInitialized(
        Span<Lz4OptimalNode> opt,
        int target,
        ref int initializedEnd)
#pragma warning restore CA1517
    {
        while (initializedEnd < target)
        {
            opt[++initializedEnd].Price = int.MaxValue;
        }
    }

    private static void RelaxLiteral(
        Span<Lz4OptimalNode> opt,
        int cur,
        ref int initializedEnd)
    {
        var next = cur + 1;
        EnsureInitialized(opt, next, ref initializedEnd);
        var newLitLen = opt[cur].LiteralLength + 1;
        var extraDelta = newLitLen >= 15 && ((newLitLen - 15) % 255) == 0 ? 1 : 0;
        var price = opt[cur].Price + 1 + extraDelta;
        if (price < opt[next].Price)
        {
            opt[next] = new Lz4OptimalNode
            {
                Price = price,
                LiteralLength = newLitLen,
                MatchLength = 0,
                Offset = 0,
            };
        }
    }

    private static void RelaxMatch(
        Span<Lz4OptimalNode> opt,
        int cur,
        int offset,
        int matchLength,
        ref int initializedEnd)
    {
        EnsureInitialized(opt, cur + matchLength, ref initializedEnd);
        var basePrice = opt[cur].Price + 3;
        for (var len = Lz4BlockCodec.MinMatch; len <= matchLength; len++)
        {
            var price = basePrice + Lz4BlockCodec.ExtraLengthBytes(len - Lz4BlockCodec.MinMatch);
            var target = cur + len;
            if (price < opt[target].Price
                || (price == opt[target].Price && opt[target].LiteralLength > 0))
            {
                opt[target] = new Lz4OptimalNode
                {
                    Price = price,
                    LiteralLength = 0,
                    MatchLength = len,
                    Offset = (ushort)offset,
                };
            }
        }
    }

#pragma warning disable CA1517 // Span element field Price is mutated in place during backtracking.
    private static bool EmitOptimalSegment(
        ReadOnlySpan<byte> source,
        Span<byte> destination,
        Span<Lz4OptimalNode> opt,
        int basePos,
        int lastPos,
        ref int anchor,
        ref int outPos)
#pragma warning restore CA1517
    {
        var head = -1;
        var idx = lastPos;
        while (idx > 0)
        {
            var matchLength = opt[idx].MatchLength;
            if (matchLength == 0)
            {
                idx--;
                continue;
            }

            // Reuse Price as a forward linked-list pointer for replaying backtracked matches in order.
            opt[idx].Price = head;
            head = idx;
            idx -= matchLength;
        }

        for (var matchEnd = head; matchEnd >= 0; matchEnd = opt[matchEnd].Price)
        {
            var matchLength = opt[matchEnd].MatchLength;
            var matchStart = basePos + matchEnd - matchLength;
            if (!Lz4BlockCodec.TryWriteSequence(
                    source[anchor..matchStart],
                    opt[matchEnd].Offset,
                    matchLength,
                    destination,
                    ref outPos))
            {
                return false;
            }

            anchor = matchStart + matchLength;
        }

        return true;
    }

    private static bool FinalizeBlock(
        ReadOnlySpan<byte> source,
        int anchor,
        Span<byte> destination,
        ref int outPos,
        out int written)
    {
        if (!Lz4BlockCodec.TryWriteLastLiterals(source[anchor..], destination, ref outPos)
            || outPos >= source.Length)
        {
            written = 0;
            return false;
        }

        written = outPos;
        return true;
    }
}
