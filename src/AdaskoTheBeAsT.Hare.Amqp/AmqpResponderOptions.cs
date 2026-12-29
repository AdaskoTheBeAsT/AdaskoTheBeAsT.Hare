using System;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Settings of an <see cref="AmqpResponder"/>.</summary>
public sealed record AmqpResponderOptions
{
    public AmqpResponderOptions(string queue)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        Queue = queue;
    }

    /// <summary>Gets the queue from which requests are consumed.</summary>
    public string Queue { get; }

    /// <summary>Gets how many request messages without a decision the broker may hand to this responder.</summary>
    public int Credit { get; init; } = 100;

    /// <summary>Gets how many request handlers run at the same time.</summary>
    public int Concurrency { get; init; } = 1;

    /// <summary>Gets what happens to a request when its handler throws.</summary>
    public AmqpHandlerErrorAction OnHandlerError { get; init; } = AmqpHandlerErrorAction.Requeue;

    /// <summary>Throws when a setting is not usable.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Credit);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(Credit, 1 << 20);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Concurrency);
    }
}
