using System;

namespace AdaskoTheBeAsT.Hare.Core;

/// <summary>The broker answered a request with an error.</summary>
public class BrokerException : HareException
{
    public BrokerException()
        : base("The broker returned an error.")
    {
    }

    public BrokerException(string message)
        : base(message)
    {
    }

    public BrokerException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Gets the protocol-specific error code, or zero when the protocol has none.</summary>
    public int Code { get; init; }

    /// <summary>Gets the error name, for example <c>amqp:not-found</c>, when the protocol uses names.</summary>
    public string? Condition { get; init; }

    /// <summary>Gets a value indicating whether repeating the request later can succeed.</summary>
    public bool IsTransient { get; init; }
}
