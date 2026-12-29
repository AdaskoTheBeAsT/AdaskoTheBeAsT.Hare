using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>An error that the broker reports for a connection, a session, a link or a message.</summary>
internal sealed class AmqpErrorInfo
{
    internal AmqpErrorInfo(
        string condition,
        string? description,
        AmqpMap? details)
    {
        Condition = condition;
        Description = description;
        Details = details;
    }

    public string Condition { get; }

    public string? Description { get; }

    public AmqpMap? Details { get; }

    /// <summary>Reads the next field as an error, or returns null when there is none.</summary>
    public static AmqpErrorInfo? Read(ref FieldReader fields)
    {
        if (!fields.TryReadDescribed(out var descriptor, out var error))
        {
            return null;
        }

        if (descriptor != PerformativeCode.Error)
        {
            throw new HareProtocolException("The broker sent an error of an unknown type.");
        }

        var condition = error.RequireText("condition");
        var description = error.ReadText();
        return new AmqpErrorInfo(condition, description, error.ReadMap());
    }

    /// <summary>Creates the exception for the callers.</summary>
    /// <param name="what">What the broker ended, for example <c>the session</c>.</param>
    public BrokerException ToException(string what) =>
        new($"The broker closed {what}: {ToString()}")
        {
            Condition = Condition,
            IsTransient = ErrorCondition.IsTransient(Condition),
        };

    public override string ToString() => Description is null ? Condition : $"{Condition} ({Description})";
}
