using System;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Where a message goes. The text form can be used as <c>To</c> of a message.</summary>
public sealed record AmqpAddress
{
    private readonly string _path;

    private AmqpAddress(string path)
    {
        _path = path;
    }

    /// <summary>Returns the address of a queue.</summary>
    public static AmqpAddress Queue(string queue)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        return new AmqpAddress($"/queues/{Uri.EscapeDataString(queue)}");
    }

    /// <summary>Returns the address of an exchange. The default exchange has none, use <see cref="Queue"/>.</summary>
    /// <param name="exchange">The name of the exchange.</param>
    /// <param name="routingKey">The routing key of all messages.</param>
    public static AmqpAddress Exchange(
        string exchange,
        string routingKey = "")
    {
        ArgumentException.ThrowIfNullOrEmpty(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        var path = $"/exchanges/{Uri.EscapeDataString(exchange)}";
        return new AmqpAddress(routingKey.Length == 0 ? path : $"{path}/{Uri.EscapeDataString(routingKey)}");
    }

    public override string ToString() => _path;
}
