namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>What happens when a handler throws.</summary>
public enum StreamHandlerErrorAction
{
    /// <summary>The consumer ends, and its close reason holds the exception. The message does not count as handled.</summary>
    Stop = 0,

    /// <summary>The error is logged, and the message counts as handled.</summary>
    Skip = 1,
}
