using System;
using System.Buffers.Binary;
using System.Numerics;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>The 32-bit MurmurHash3 for x86.</summary>
internal static class MurmurHash3
{
    private const uint Multiplier1 = 0xcc9e2d51;
    private const uint Multiplier2 = 0x1b873593;

    public static uint Compute(
        ReadOnlySpan<byte> data,
        uint seed)
    {
        var hash = seed;
        var rest = data;
        while (rest.Length >= sizeof(uint))
        {
            hash ^= Mix(BinaryPrimitives.ReadUInt32LittleEndian(rest));
            hash = (BitOperations.RotateLeft(hash, 13) * 5) + 0xe6546b64;
            rest = rest[sizeof(uint)..];
        }

        var tail = 0u;
        for (var i = rest.Length - 1; i >= 0; i--)
        {
            tail = (tail << 8) | rest[i];
        }

        hash ^= Mix(tail) ^ (uint)data.Length;
        hash = (hash ^ (hash >> 16)) * 0x85ebca6b;
        hash = (hash ^ (hash >> 13)) * 0xc2b2ae35;
        return hash ^ (hash >> 16);
    }

    private static uint Mix(uint block) => BitOperations.RotateLeft(block * Multiplier1, 15) * Multiplier2;
}
