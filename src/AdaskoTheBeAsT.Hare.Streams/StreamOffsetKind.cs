namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>The kinds of <see cref="StreamOffset"/>. The values are those of the protocol.</summary>
public enum StreamOffsetKind
{
    /// <summary>Not set.</summary>
    None = 0,

    /// <summary>The oldest message that the stream still has.</summary>
    First = 1,

    /// <summary>The start of the newest chunk, which can hold several messages.</summary>
    Last = 2,

    /// <summary>Only messages that are published from now on.</summary>
    Next = 3,

    /// <summary>One offset.</summary>
    Offset = 4,

    /// <summary>The first chunk that was stored at a time or later.</summary>
    Timestamp = 5,
}
