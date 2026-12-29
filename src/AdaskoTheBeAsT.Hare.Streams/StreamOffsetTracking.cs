namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Whether a consumer stores its position in the broker.</summary>
public enum StreamOffsetTracking
{
    /// <summary>Nothing is stored. A new consumer starts at the configured offset.</summary>
    None = 0,

    /// <summary>The handler, or other code of the application, decides which offsets are stored.</summary>
    Manual = 1,

    /// <summary>The consumer stores the offset of the last message that was handled, in intervals and when it is closed.</summary>
    Automatic = 2,
}
