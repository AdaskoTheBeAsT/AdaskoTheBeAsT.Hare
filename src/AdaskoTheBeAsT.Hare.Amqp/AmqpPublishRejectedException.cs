using System;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>The broker did not accept a message.</summary>
public sealed class AmqpPublishRejectedException : PublishRejectedException
{
    public AmqpPublishRejectedException()
    {
    }

    public AmqpPublishRejectedException(string message)
        : base(message)
    {
    }

    public AmqpPublishRejectedException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <summary>
    /// Gets the answer. <see cref="AmqpOutcome.Released"/> means that no queue is bound for the message.
    /// </summary>
    public AmqpOutcome Outcome { get; init; } = AmqpOutcome.Rejected;

    /// <summary>Gets the error name of a rejected message, if the broker sent one.</summary>
    public string? Condition { get; init; }

    /// <summary>Gets the queue that refused the message, if the broker named it.</summary>
    public string? Queue { get; init; }

    /// <summary>Gets why the queue refused the message, for example <c>maxlen</c>, if the broker said so.</summary>
    public string? Reason { get; init; }
}
