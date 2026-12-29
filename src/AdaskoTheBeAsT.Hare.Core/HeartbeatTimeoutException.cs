using System;

namespace AdaskoTheBeAsT.Hare.Core;

/// <summary>The peer sent nothing for too long, so the connection was treated as dead.</summary>
public sealed class HeartbeatTimeoutException : ConnectionClosedException
{
    public HeartbeatTimeoutException()
        : base("The peer stopped sending heartbeats.")
    {
    }

    public HeartbeatTimeoutException(string message)
        : base(message)
    {
    }

    public HeartbeatTimeoutException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }
}
