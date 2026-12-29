namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>The life of a session. It only moves forward.</summary>
internal enum SessionState
{
    Opening = 0,
    Open,

    /// <summary>This client sent the end and waits for the answer.</summary>
    Ending,
    Ended,
}
