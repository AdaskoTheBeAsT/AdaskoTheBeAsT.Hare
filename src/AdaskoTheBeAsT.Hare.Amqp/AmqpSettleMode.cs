namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Who tells the broker that a message was processed.</summary>
public enum AmqpSettleMode
{
    /// <summary>The consumer accepts a message when its handler returned, unless the handler settled it.</summary>
    OnSuccess = 0,

    /// <summary>
    /// The application settles every message, also after the handler returned. Until then the message counts against
    /// <see cref="AmqpConsumerOptions.Credit"/>.
    /// </summary>
    Manual,

    /// <summary>The broker forgets a message as soon as it is sent. Messages can be lost.</summary>
    PreSettled,
}
