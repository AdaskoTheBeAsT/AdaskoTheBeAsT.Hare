namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>What happens to a message whose handler failed.</summary>
public enum AmqpHandlerErrorAction
{
    /// <summary>
    /// The message goes back to the queue. A quorum queue counts the attempt and applies its delivery limit.
    /// </summary>
    Requeue = 0,

    /// <summary>The message is dead-lettered, or dropped when the queue has no dead letter exchange.</summary>
    Discard,
}
