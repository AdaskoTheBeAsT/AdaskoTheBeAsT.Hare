using System;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>The broker returned a mandatory message, because no queue got it.</summary>
public class Amqp091MessageReturnedException : PublishRejectedException
{
    public Amqp091MessageReturnedException()
        : base("The broker returned the message.")
    {
    }

    public Amqp091MessageReturnedException(string message)
        : base(message)
    {
    }

    public Amqp091MessageReturnedException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Gets the reply code, for example 312.</summary>
    public int ReplyCode { get; init; }

    /// <summary>Gets the reply text, for example <c>NO_ROUTE</c>.</summary>
    public string ReplyText { get; init; } = string.Empty;

    public string Exchange { get; init; } = string.Empty;

    public string RoutingKey { get; init; } = string.Empty;
}
