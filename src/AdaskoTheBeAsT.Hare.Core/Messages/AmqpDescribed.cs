using System;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>An AMQP 1.0 value with a descriptor that gives it a meaning.</summary>
public sealed class AmqpDescribed : IEquatable<AmqpDescribed>
{
    public AmqpDescribed(
        AmqpValue descriptor,
        AmqpValue value)
    {
        Descriptor = descriptor;
        Value = value;
    }

    /// <summary>Gets the descriptor, a symbol or an unsigned long.</summary>
    public AmqpValue Descriptor { get; }

    public AmqpValue Value { get; }

    public bool Equals(AmqpDescribed? other) =>
        other is not null && Descriptor.Equals(other.Descriptor) && Value.Equals(other.Value);

    public override bool Equals(object? obj) => Equals(obj as AmqpDescribed);

    public override int GetHashCode() => HashCode.Combine(Descriptor, Value);

    public override string ToString() => $"@{Descriptor}({Value})";
}
