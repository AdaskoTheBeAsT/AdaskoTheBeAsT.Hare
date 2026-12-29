namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>The first octet of a frame, and the sizes that every frame has in common.</summary>
internal static class FrameTypes
{
    public const byte Method = 1;
    public const byte Header = 2;
    public const byte Body = 3;
    public const byte Heartbeat = 8;

    /// <summary>The last octet of every frame.</summary>
    public const byte End = 206;

    /// <summary>The type, the channel number and the payload size.</summary>
    public const int HeaderSize = 7;

    /// <summary>The header plus the end octet.</summary>
    public const int Overhead = HeaderSize + 1;

    /// <summary>The smallest frame size that a peer may negotiate.</summary>
    public const int MinimumMaxSize = 4096;
}
