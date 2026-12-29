using System;

namespace AdaskoTheBeAsT.Hare.Core;

/// <summary>Base type of every error raised by the Hare clients, apart from timeouts and cancellation.</summary>
public class HareException : Exception
{
    public HareException()
    {
    }

    public HareException(string message)
        : base(message)
    {
    }

    public HareException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }
}
