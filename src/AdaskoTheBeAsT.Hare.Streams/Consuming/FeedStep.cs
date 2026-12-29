namespace AdaskoTheBeAsT.Hare.Streams.Consuming;

/// <summary>What the worker of a consumer has to do next.</summary>
internal enum FeedStep
{
    /// <summary>Wait for the queue.</summary>
    Wait = 0,

    /// <summary>Call the handler.</summary>
    Message = 1,

    /// <summary>Answer a change of the single active consumer.</summary>
    Update = 2,

    /// <summary>End, because the consumer is closed.</summary>
    End = 3,
}
