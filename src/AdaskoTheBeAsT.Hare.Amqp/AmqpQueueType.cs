namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>The kinds of queues.</summary>
public enum AmqpQueueType
{
    /// <summary>A queue on one node.</summary>
    Classic = 0,

    /// <summary>A replicated queue. It counts failed deliveries.</summary>
    Quorum,

    /// <summary>A replicated log that consumers can read more than once.</summary>
    Stream,
}
