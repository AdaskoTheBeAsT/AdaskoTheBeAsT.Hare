using System;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>The broker answered a message with a publish error, so the message is not in the stream.</summary>
public sealed class StreamPublishRejectedException : PublishRejectedException
{
    public StreamPublishRejectedException()
    {
    }

    public StreamPublishRejectedException(string message)
        : base(message)
    {
    }

    public StreamPublishRejectedException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Gets the reason that the broker gave.</summary>
    public StreamResponseCode Code { get; init; }
}
