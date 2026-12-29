using System;
using System.Numerics;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>CRC-32C (Castagnoli) and the Snappy framing checksum mask.</summary>
internal static class Crc32C
{
    private const uint Polynomial = 0x82F63B78U;
    private const uint MaskDelta = 0xa282ead8U;
    private static readonly uint[] Table = BuildTable();

    public static uint Hash(ReadOnlySpan<byte> data)
    {
        var crc = uint.MaxValue;
        foreach (var value in data)
        {
            crc = Table[(crc ^ value) & 0xFF] ^ (crc >> 8);
        }

        return crc ^ uint.MaxValue;
    }

    public static uint Mask(uint crc) => unchecked(BitOperations.RotateRight(crc, 15) + MaskDelta);

    private static uint[] BuildTable()
    {
        var table = new uint[256];
        for (uint i = 0; i < 256; i++)
        {
            var entry = i;
            for (var bit = 0; bit < 8; bit++)
            {
                entry = (entry & 1) != 0
                    ? (entry >> 1) ^ Polynomial
                    : entry >> 1;
            }

            table[i] = entry;
        }

        return table;
    }
}
