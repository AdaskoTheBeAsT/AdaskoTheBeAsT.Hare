using System;

namespace AdaskoTheBeAsT.Hare.Core;

/// <summary>The broker answered a publish with a negative outcome. The message was not accepted.</summary>
public class PublishRejectedException : HareException
{
    public PublishRejectedException()
        : base("The broker rejected the message.")
    {
    }

    public PublishRejectedException(string message)
        : base(message)
    {
    }

    public PublishRejectedException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }
}
