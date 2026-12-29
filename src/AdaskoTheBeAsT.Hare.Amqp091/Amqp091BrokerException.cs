using System;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// The broker closed the channel or the connection because of an error. <see cref="BrokerException.Code"/> is the reply
/// code, for example 404, and <see cref="BrokerException.Condition"/> its name, for example <c>NOT_FOUND</c>.
/// </summary>
public class Amqp091BrokerException : BrokerException
{
    public Amqp091BrokerException()
    {
    }

    public Amqp091BrokerException(string message)
        : base(message)
    {
    }

    public Amqp091BrokerException(
        string message,
        Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Gets the class of the method that failed, or zero when the broker names none.</summary>
    public int ClassId { get; init; }

    /// <summary>Gets the number of the method that failed, or zero when the broker names none.</summary>
    public int MethodId { get; init; }

    internal bool IsCausedBy(uint method) => method != 0 && method == (uint)((ClassId << 16) | MethodId);
}
