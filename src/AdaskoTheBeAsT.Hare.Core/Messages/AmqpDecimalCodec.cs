using System;
using System.Buffers.Binary;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>
/// Encodes and decodes AMQP 1.0 decimal values (IEEE 754-2008 decimal32, decimal64 and decimal128 in Binary Integer
/// Decimal layout, big-endian).
/// </summary>
internal static class AmqpDecimalCodec
{
    private const int Decimal32Bias = 101;
    private const int Decimal32MinExponent = -101;
    private const int Decimal32MaxExponent = 90;
    private const uint Decimal32MaxSignificand = 9_999_999U;
    private const uint Decimal32SmallSignificandMask = 0x007F_FFFFU;
    private const uint Decimal32LargeSignificandMask = 0x001F_FFFFU;
    private const uint Decimal32ImplicitHighBit = 0x0080_0000U;
    private const uint Decimal32SignMask = 0x8000_0000U;
    private const uint Decimal32LargePrefix = 0x6000_0000U;
    private const uint Decimal32SpecialMask = 0x7800_0000U;

    private const int Decimal64Bias = 398;
    private const int Decimal64MinExponent = -398;
    private const int Decimal64MaxExponent = 369;
    private const ulong Decimal64MaxSignificand = 9_999_999_999_999_999UL;
    private const ulong Decimal64SmallSignificandMask = 0x001F_FFFF_FFFF_FFFFUL;
    private const ulong Decimal64LargeSignificandMask = 0x0007_FFFF_FFFF_FFFFUL;
    private const ulong Decimal64ImplicitHighBit = 0x0020_0000_0000_0000UL;
    private const ulong Decimal64SignMask = 0x8000_0000_0000_0000UL;
    private const ulong Decimal64LargePrefix = 0x6000_0000_0000_0000UL;
    private const ulong Decimal64SpecialMask = 0x7800_0000_0000_0000UL;

    private const int Decimal128Bias = 6176;
    private const ulong Decimal128SmallHighMask = 0x0001_FFFF_FFFF_FFFFUL;
    private const ulong Decimal128SignMask = 0x8000_0000_0000_0000UL;
    private const ulong Decimal128LargePrefix = 0x6000_0000_0000_0000UL;
    private const ulong Decimal128SpecialMask = 0x7800_0000_0000_0000UL;

    private const int MaxDotNetScale = 28;
    private const int MaxPositiveDotNetExponent = 28;
    private const int MaxEffectiveNegativeExponent = 63;

    // 10^34 - 1 = 0x0001_ED09_BEAD_87C0_378D_8E63_FFFF_FFFF.
    private static readonly UInt128 Decimal128MaxSignificand =
        new(0x0001_ED09_BEAD_87C0UL, 0x378D_8E63_FFFF_FFFFUL);

    // 2^96 - 1 = decimal.MaxValue coefficient.
    private static readonly UInt128 MaxDotNetSignificand =
        new(0x0000_0000_FFFF_FFFFUL, 0xFFFF_FFFF_FFFF_FFFFUL);

    private static readonly UInt128 MaxDotNetSignificandDiv10 = MaxDotNetSignificand / 10;

    /// <summary>Writes a decimal with the shortest IEEE 754-2008 BID format code that preserves it exactly.</summary>
    public static void WriteShortest(
        PooledBufferWriter writer,
        decimal value)
    {
        Decompose(value, out var isNegative, out var significand, out var exponent);
        if (significand <= Decimal32MaxSignificand
            && exponent is >= Decimal32MinExponent and <= Decimal32MaxExponent)
        {
            writer.WriteByte(AmqpFormatCode.Decimal32);
            writer.WriteUInt32(EncodeDecimal32(isNegative, (uint)significand, exponent));
            return;
        }

        if (significand <= Decimal64MaxSignificand
            && exponent is >= Decimal64MinExponent and <= Decimal64MaxExponent)
        {
            writer.WriteByte(AmqpFormatCode.Decimal64);
            writer.WriteUInt64(EncodeDecimal64(isNegative, (ulong)significand, exponent));
            return;
        }

        writer.WriteByte(AmqpFormatCode.Decimal128);
        WriteDecimal128Payload(writer, isNegative, significand, exponent);
    }

    /// <summary>Writes the 16-byte big-endian payload of a decimal128 without its format code.</summary>
    public static void WriteDecimal128Payload(
        PooledBufferWriter writer,
        decimal value)
    {
        Decompose(value, out var isNegative, out var significand, out var exponent);
        WriteDecimal128Payload(writer, isNegative, significand, exponent);
    }

    public static decimal ReadDecimal32(ReadOnlySpan<byte> bytes)
    {
        var bits = BinaryPrimitives.ReadUInt32BigEndian(bytes);
        var isNegative = (bits & Decimal32SignMask) != 0;
        if ((bits & Decimal32SpecialMask) == Decimal32SpecialMask)
        {
            throw new HareProtocolException("AMQP decimal32 NaN and infinity values cannot be represented as decimal.");
        }

        int biasedExponent;
        uint significand;
        if ((bits & Decimal32LargePrefix) == Decimal32LargePrefix)
        {
            biasedExponent = (int)((bits >> 21) & 0xFFU);
            significand = Decimal32ImplicitHighBit | (bits & Decimal32LargeSignificandMask);
            if (significand > Decimal32MaxSignificand)
            {
                significand = 0;
            }
        }
        else
        {
            biasedExponent = (int)((bits >> 23) & 0xFFU);
            significand = bits & Decimal32SmallSignificandMask;
        }

        return Compose(isNegative, significand, biasedExponent - Decimal32Bias);
    }

    public static decimal ReadDecimal64(ReadOnlySpan<byte> bytes)
    {
        var bits = BinaryPrimitives.ReadUInt64BigEndian(bytes);
        var isNegative = (bits & Decimal64SignMask) != 0;
        if ((bits & Decimal64SpecialMask) == Decimal64SpecialMask)
        {
            throw new HareProtocolException("AMQP decimal64 NaN and infinity values cannot be represented as decimal.");
        }

        int biasedExponent;
        ulong significand;
        if ((bits & Decimal64LargePrefix) == Decimal64LargePrefix)
        {
            biasedExponent = (int)((bits >> 51) & 0x3FFUL);
            significand = Decimal64ImplicitHighBit | (bits & Decimal64LargeSignificandMask);
            if (significand > Decimal64MaxSignificand)
            {
                significand = 0;
            }
        }
        else
        {
            biasedExponent = (int)((bits >> 53) & 0x3FFUL);
            significand = bits & Decimal64SmallSignificandMask;
        }

        return Compose(isNegative, significand, biasedExponent - Decimal64Bias);
    }

    public static decimal ReadDecimal128(ReadOnlySpan<byte> bytes)
    {
        var high = BinaryPrimitives.ReadUInt64BigEndian(bytes);
        var low = BinaryPrimitives.ReadUInt64BigEndian(bytes[sizeof(ulong)..]);
        var isNegative = (high & Decimal128SignMask) != 0;
        if ((high & Decimal128SpecialMask) == Decimal128SpecialMask)
        {
            throw new HareProtocolException(
                "AMQP decimal128 NaN and infinity values cannot be represented as decimal.");
        }

        int biasedExponent;
        UInt128 significand;
        if ((high & Decimal128LargePrefix) == Decimal128LargePrefix)
        {
            // Any 114-bit significand with the implicit leading 100 is at least 2^113, which exceeds 10^34 - 1 and is
            // non-canonical per IEEE 754-2008 §3.5.2 (its value is zero).
            biasedExponent = (int)((high >> 47) & 0x3FFFUL);
            significand = UInt128.Zero;
        }
        else
        {
            biasedExponent = (int)((high >> 49) & 0x3FFFUL);
            significand = new UInt128(high & Decimal128SmallHighMask, low);
            if (significand > Decimal128MaxSignificand)
            {
                significand = UInt128.Zero;
            }
        }

        return Compose(isNegative, significand, biasedExponent - Decimal128Bias);
    }

    private static void Decompose(
        decimal value,
        out bool isNegative,
        out UInt128 significand,
        out int exponent)
    {
        Span<int> bits = stackalloc int[4];
        _ = decimal.GetBits(value, bits);
        var low = unchecked((uint)bits[0]);
        var mid = unchecked((uint)bits[1]);
        var high = unchecked((uint)bits[2]);
        var flags = bits[3];
        isNegative = (flags & int.MinValue) != 0;
        var scale = (flags >> 16) & 0x7F;
        exponent = -scale;
        significand = new UInt128(high, ((ulong)mid << 32) | low);
    }

    private static uint EncodeDecimal32(
        bool isNegative,
        uint significand,
        int exponent)
    {
        var sign = isNegative ? Decimal32SignMask : 0U;
        var biased = (uint)(exponent + Decimal32Bias);
        return significand <= Decimal32SmallSignificandMask
            ? sign | (biased << 23) | significand
            : sign | Decimal32LargePrefix | (biased << 21) | (significand & Decimal32LargeSignificandMask);
    }

    private static ulong EncodeDecimal64(
        bool isNegative,
        ulong significand,
        int exponent)
    {
        var sign = isNegative ? Decimal64SignMask : 0UL;
        var biased = (ulong)(exponent + Decimal64Bias);
        return significand <= Decimal64SmallSignificandMask
            ? sign | (biased << 53) | significand
            : sign | Decimal64LargePrefix | (biased << 51) | (significand & Decimal64LargeSignificandMask);
    }

    private static void WriteDecimal128Payload(
        PooledBufferWriter writer,
        bool isNegative,
        UInt128 significand,
        int exponent)
    {
        // Every System.Decimal has at most 29 decimal digits, which is well below 2^113, so the short combination field
        // always applies.
        var sign = isNegative ? Decimal128SignMask : 0UL;
        var biased = (ulong)(exponent + Decimal128Bias);
        var high = sign | (biased << 49) | (ulong)(significand >> 64);
        var low = (ulong)significand;
        writer.WriteUInt64(high);
        writer.WriteUInt64(low);
    }

    private static decimal Compose(
        bool isNegative,
        UInt128 significand,
        int exponent)
    {
        if (significand == UInt128.Zero)
        {
            var zeroScale = exponent < 0 ? (byte)Math.Min(-exponent, MaxDotNetScale) : (byte)0;
            return new decimal(0, 0, 0, isNegative, zeroScale);
        }

        if (exponent > 0)
        {
            return ComposePositiveExponent(isNegative, significand, exponent);
        }

        return ComposeNegativeExponent(isNegative, significand, -exponent);
    }

    private static decimal ComposePositiveExponent(
        bool isNegative,
        UInt128 significand,
        int exponent)
    {
        if (exponent > MaxPositiveDotNetExponent)
        {
            throw OutOfRange();
        }

        for (var i = 0; i < exponent; i++)
        {
            if (significand > MaxDotNetSignificandDiv10)
            {
                throw OutOfRange();
            }

            significand *= 10;
        }

        return BuildDecimal(isNegative, significand, scale: 0);
    }

    private static decimal ComposeNegativeExponent(
        bool isNegative,
        UInt128 significand,
        int scale)
    {
        if (scale > MaxEffectiveNegativeExponent)
        {
            return new decimal(0, 0, 0, isNegative, MaxDotNetScale);
        }

        var hadDiscardedNonZero = false;
        while ((scale > MaxDotNetScale || significand > MaxDotNetSignificand)
               && scale > 0)
        {
            (significand, var remainder) = UInt128.DivRem(significand, 10);
            scale--;
            if (scale <= MaxDotNetScale
                && significand <= MaxDotNetSignificand)
            {
                significand = RoundToEven(significand, remainder, hadDiscardedNonZero, scale);
                hadDiscardedNonZero = false;
            }
            else if (remainder != 0)
            {
                hadDiscardedNonZero = true;
            }
        }

        if (significand > MaxDotNetSignificand)
        {
            throw OutOfRange();
        }

        return BuildDecimal(isNegative, significand, (byte)scale);
    }

    private static UInt128 RoundToEven(
        UInt128 significand,
        UInt128 remainder,
        bool hadDiscardedNonZero,
        int scale)
    {
        var roundUp = remainder > 5
                      || (remainder == 5 && (hadDiscardedNonZero || (significand & 1) != 0));
        if (!roundUp)
        {
            return significand;
        }

        significand++;
        if (significand > MaxDotNetSignificand
            && scale == 0)
        {
            throw OutOfRange();
        }

        return significand;
    }

    private static decimal BuildDecimal(
        bool isNegative,
        UInt128 significand,
        byte scale)
    {
        var low = unchecked((int)(uint)significand);
        var mid = unchecked((int)(uint)(significand >> 32));
        var high = unchecked((int)(uint)(significand >> 64));
        return new decimal(low, mid, high, isNegative, scale);
    }

    private static HareProtocolException OutOfRange() =>
        new("The AMQP decimal value is out of range for System.Decimal.");
}
