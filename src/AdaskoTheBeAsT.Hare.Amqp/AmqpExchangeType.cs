namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>The exchange types that every broker has. Plugins add others.</summary>
public static class AmqpExchangeType
{
    public const string Direct = "direct";
    public const string Fanout = "fanout";
    public const string Topic = "topic";
    public const string Headers = "headers";
}
