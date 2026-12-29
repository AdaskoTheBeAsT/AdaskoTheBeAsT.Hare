using System;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Where in a stream a consumer starts.</summary>
public sealed class AmqpStreamOffset
{
    private AmqpStreamOffset(AmqpValue value)
    {
        Value = value;
    }

    /// <summary>Gets the oldest message that the stream still has.</summary>
    public static AmqpStreamOffset First { get; } = new("first");

    /// <summary>Gets the last block of messages.</summary>
    public static AmqpStreamOffset Last { get; } = new("last");

    /// <summary>
    /// Gets the first message that is published after the consumer attached. This is the default of the broker. A
    /// consumer that got no message yet skips what is published while its connection is lost.
    /// </summary>
    public static AmqpStreamOffset Next { get; } = new("next");

    internal AmqpValue Value { get; }

    /// <summary>Starts with this message.</summary>
    public static AmqpStreamOffset FromOffset(long offset)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        return new AmqpStreamOffset(offset);
    }

    /// <summary>Starts with the block of messages that contains this time, so older messages can arrive first.</summary>
    public static AmqpStreamOffset FromTimestamp(DateTimeOffset time) => new(time);

    /// <summary>Starts this long before now.</summary>
    public static AmqpStreamOffset FromAge(TimeSpan age)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(age, TimeSpan.FromSeconds(1));
        return new AmqpStreamOffset(string.Create(CultureInfo.InvariantCulture, $"{(long)age.TotalSeconds}s"));
    }

    public override string ToString() => Value.ToString();
}
