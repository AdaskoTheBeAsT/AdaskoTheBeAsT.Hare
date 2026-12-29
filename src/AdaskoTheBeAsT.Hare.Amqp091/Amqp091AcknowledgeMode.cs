namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Who acknowledges the messages of a consumer.</summary>
public enum Amqp091AcknowledgeMode
{
    /// <summary>The client acknowledges a message after its handler returned, unless the handler settled it.</summary>
    OnSuccess = 0,

    /// <summary>The application settles every message. It can do so after the handler returned.</summary>
    Manual = 1,

    /// <summary>
    /// The broker counts a message as acknowledged when it sends it. Messages that are on their way when the connection
    /// breaks are lost.
    /// </summary>
    None = 2,
}
