using System;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Settings of a consumer.</summary>
public sealed record Amqp091ConsumerOptions
{
    /// <summary>Gets the queue to read.</summary>
    public required string Queue { get; init; }

    /// <summary>
    /// Gets the number of messages that the broker sends ahead. Without acknowledgement it is the size of the local
    /// queue. When that is full, the connection stops reading, which holds up everything else on it.
    /// </summary>
    public ushort Prefetch { get; init; } = 100;

    /// <summary>Gets the number of handlers that run at the same time. Only 1 keeps the order of the queue.</summary>
    public int Concurrency { get; init; } = 1;

    public Amqp091AcknowledgeMode AcknowledgeMode { get; init; }

    /// <summary>Gets what happens to a message whose handler failed. Manual acknowledgement ignores it.</summary>
    public Amqp091HandlerErrorAction OnHandlerError { get; init; }

    /// <summary>Gets a value indicating whether no other consumer may read the queue.</summary>
    public bool Exclusive { get; init; }

    /// <summary>Gets additional arguments, for example <c>x-priority</c> or <c>x-stream-offset</c>.</summary>
    public AmqpMap? Arguments { get; init; }

    /// <summary>Gets the name of the consumer, or <see langword="null"/> for a random one.</summary>
    public string? ConsumerTag { get; init; }

    /// <summary>Throws an <see cref="ArgumentException"/> when a value cannot work.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrEmpty(Queue);
        ArgumentOutOfRangeException.ThrowIfZero(Prefetch);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Concurrency);
        ValidateEnum(AcknowledgeMode, nameof(AcknowledgeMode));
        ValidateEnum(OnHandlerError, nameof(OnHandlerError));
        if (ConsumerTag is not null)
        {
            ArgumentException.ThrowIfNullOrEmpty(ConsumerTag);
        }
    }

    private static void ValidateEnum<TEnum>(
        TEnum value,
        string name)
        where TEnum : struct, Enum
    {
        if (!Enum.IsDefined(value))
        {
            throw new ArgumentOutOfRangeException(name, value, "The value is not known.");
        }
    }
}
