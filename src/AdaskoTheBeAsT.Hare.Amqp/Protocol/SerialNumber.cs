namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>Arithmetic for 32-bit counters that wrap around (RFC 1982).</summary>
internal static class SerialNumber
{
    /// <summary>Returns how far <paramref name="left"/> is ahead of <paramref name="right"/>.</summary>
    public static int Distance(
        uint left,
        uint right) =>
        unchecked((int)(left - right));
}
