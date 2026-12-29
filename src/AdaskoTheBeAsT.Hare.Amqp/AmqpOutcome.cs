namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>The answer of the broker to a published message.</summary>
public enum AmqpOutcome
{
    /// <summary>All queues that got the message stored it.</summary>
    Accepted = 0,

    /// <summary>At least one queue refused the message, for example because it is full.</summary>
    Rejected,

    /// <summary>The message was not routed to any queue.</summary>
    Released,

    /// <summary>The broker gave the message back with changes. RabbitMQ does not use it for publishers.</summary>
    Modified,
}
