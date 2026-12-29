using System;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>The settings of an exchange to declare.</summary>
public sealed record AmqpExchangeDefinition
{
    public AmqpExchangeDefinition(string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        Name = name;
    }

    public string Name { get; }

    /// <summary>Gets one of <see cref="AmqpExchangeType"/> or the name of a type from a plugin.</summary>
    public string Type { get; init; } = AmqpExchangeType.Direct;

    public bool IsDurable { get; init; } = true;

    /// <summary>Gets a value indicating whether the exchange is deleted with its last binding.</summary>
    public bool IsAutoDelete { get; init; }

    /// <summary>Gets the exchange that gets the messages that this one cannot route.</summary>
    public string? AlternateExchange { get; init; }

    public AmqpMap? Arguments { get; init; }

    internal AmqpMap CreateArguments()
    {
        var arguments = new AmqpMap();
        if (AlternateExchange is not null)
        {
            arguments["alternate-exchange"] = AlternateExchange;
        }

        foreach (var (key, value) in Arguments ?? [])
        {
            arguments[key.AsString()] = value;
        }

        return arguments;
    }
}
