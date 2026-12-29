namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>What a full queue does with the next message.</summary>
public enum AmqpQueueOverflow
{
    /// <summary>It drops or dead-letters its oldest message.</summary>
    DropHead = 0,

    /// <summary>It rejects the new message.</summary>
    RejectPublish,

    /// <summary>It rejects the new message and dead-letters it. Only classic queues can do this.</summary>
    RejectPublishAndDeadLetter,
}
