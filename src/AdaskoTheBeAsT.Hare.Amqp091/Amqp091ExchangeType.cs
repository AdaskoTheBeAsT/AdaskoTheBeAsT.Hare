namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>The exchange types that every broker has. Plugins add more, so a type is a string.</summary>
public static class Amqp091ExchangeType
{
    public const string Direct = "direct";

    public const string Fanout = "fanout";

    public const string Topic = "topic";

    public const string Headers = "headers";
}
