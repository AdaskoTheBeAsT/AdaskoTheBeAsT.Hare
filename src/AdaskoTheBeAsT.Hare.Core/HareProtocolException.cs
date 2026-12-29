using System;

namespace AdaskoTheBeAsT.Hare.Core;

/// <summary>The peer sent data that breaks the protocol. The connection that received it is closed.</summary>
public sealed class HareProtocolException : HareException
{
    public HareProtocolException()
        : base("The peer sent malformed data.")
    {
    }

    public HareProtocolException(string message)
        : base(message)
    {
    }

    public HareProtocolException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }
}
