using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>An immutable AMQP 1.0 delivery-tag with value equality for unsettled-map lookups.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct DeliveryTag : IEquatable<DeliveryTag>
{
    private readonly byte[]? _bytes;

    public DeliveryTag(byte[] bytes)
    {
        ArgumentNullException.ThrowIfNull(bytes);
        _bytes = bytes;
    }

    public bool IsEmpty => _bytes is null || _bytes.Length == 0;

    public ReadOnlySpan<byte> Span => _bytes is null ? [] : _bytes;

    public ReadOnlyMemory<byte> Memory => _bytes is null ? ReadOnlyMemory<byte>.Empty : _bytes;

    public static bool operator ==(
        DeliveryTag left,
        DeliveryTag right) =>
        left.Equals(right);

    public static bool operator !=(
        DeliveryTag left,
        DeliveryTag right) =>
        !left.Equals(right);

    public static DeliveryTag FromSpan(ReadOnlySpan<byte> bytes) => new(bytes.ToArray());

    public static DeliveryTag FromUInt64(ulong value)
    {
        var bytes = new byte[sizeof(ulong)];
        BinaryPrimitives.WriteUInt64BigEndian(bytes, value);
        return new DeliveryTag(bytes);
    }

    public bool Equals(DeliveryTag other) => Span.SequenceEqual(other.Span);

    public override bool Equals(object? obj) => obj is DeliveryTag other && Equals(other);

    public override int GetHashCode()
    {
        var hash = default(HashCode);
        hash.AddBytes(Span);
        return hash.ToHashCode();
    }
}
