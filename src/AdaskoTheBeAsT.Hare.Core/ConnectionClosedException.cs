using System;

namespace AdaskoTheBeAsT.Hare.Core;

/// <summary>The connection is closed. Work that was not confirmed before the close did not complete normally.</summary>
public class ConnectionClosedException : HareException
{
    public ConnectionClosedException()
        : base("The connection is closed.")
    {
    }

    public ConnectionClosedException(string message)
        : base(message)
    {
    }

    public ConnectionClosedException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Gets a value indicating whether this process asked for the close.</summary>
    public bool IsClientInitiated { get; init; }
}
