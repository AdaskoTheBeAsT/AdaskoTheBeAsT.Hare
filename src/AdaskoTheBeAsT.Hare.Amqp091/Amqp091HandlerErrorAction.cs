namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>What to do with a message whose handler threw an exception.</summary>
public enum Amqp091HandlerErrorAction
{
    /// <summary>
    /// The message goes back to the queue and is delivered again, possibly at once. A quorum queue counts the attempts
    /// and drops the message or dead-letters it after its delivery limit.
    /// </summary>
    Requeue = 0,

    /// <summary>The queue drops the message, or sends it to its dead letter exchange.</summary>
    Discard = 1,
}
