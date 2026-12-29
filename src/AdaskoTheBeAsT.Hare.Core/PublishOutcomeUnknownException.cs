using System;

namespace AdaskoTheBeAsT.Hare.Core;

/// <summary>
/// The connection was lost after the message was handed to it and before the broker answered.
/// The broker may or may not have stored the message.
/// </summary>
public sealed class PublishOutcomeUnknownException : HareException
{
    public PublishOutcomeUnknownException()
        : base("The connection was lost before the broker confirmed the message.")
    {
    }

    public PublishOutcomeUnknownException(string message)
        : base(message)
    {
    }

    public PublishOutcomeUnknownException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }
}
