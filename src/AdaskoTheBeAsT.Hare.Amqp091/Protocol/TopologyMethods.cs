using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>Creates the methods of the classes queue and exchange.</summary>
internal static class TopologyMethods
{
    public static MethodCall QueueDeclare(
        string queue,
        bool passive,
        bool durable,
        bool exclusive,
        bool autoDelete,
        AmqpMap? arguments) =>
        new(
            "queue.declare",
            MethodIds.QueueDeclare,
            MethodIds.QueueDeclareOk,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(queue);
                writer.WriteBits(passive, durable, exclusive, autoDelete, false);
                FieldTableWriter.WriteTable(writer, arguments);
            });

    public static MethodCall QueueBind(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments) =>
        new(
            "queue.bind",
            MethodIds.QueueBind,
            MethodIds.QueueBindOk,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(queue);
                writer.WriteShortString(exchange);
                writer.WriteShortString(routingKey);
                writer.WriteBits(false);
                FieldTableWriter.WriteTable(writer, arguments);
            });

    public static MethodCall QueueUnbind(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments) =>
        new(
            "queue.unbind",
            MethodIds.QueueUnbind,
            MethodIds.QueueUnbindOk,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(queue);
                writer.WriteShortString(exchange);
                writer.WriteShortString(routingKey);
                FieldTableWriter.WriteTable(writer, arguments);
            });

    public static MethodCall QueuePurge(string queue) =>
        new(
            "queue.purge",
            MethodIds.QueuePurge,
            MethodIds.QueuePurgeOk,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(queue);
                writer.WriteBits(false);
            });

    public static MethodCall QueueDelete(
        string queue,
        bool ifUnused,
        bool ifEmpty) =>
        new(
            "queue.delete",
            MethodIds.QueueDelete,
            MethodIds.QueueDeleteOk,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(queue);
                writer.WriteBits(ifUnused, ifEmpty, false);
            });

    public static MethodCall ExchangeDeclare(
        string exchange,
        string type,
        bool passive,
        bool durable,
        bool autoDelete,
        bool isInternal,
        AmqpMap? arguments) =>
        new(
            "exchange.declare",
            MethodIds.ExchangeDeclare,
            MethodIds.ExchangeDeclareOk,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(exchange);
                writer.WriteShortString(type);
                writer.WriteBits(passive, durable, autoDelete, isInternal, false);
                FieldTableWriter.WriteTable(writer, arguments);
            });

    public static MethodCall ExchangeDelete(
        string exchange,
        bool ifUnused) =>
        new(
            "exchange.delete",
            MethodIds.ExchangeDelete,
            MethodIds.ExchangeDeleteOk,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(exchange);
                writer.WriteBits(ifUnused, false);
            });

    public static MethodCall ExchangeBind(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments) =>
        BindExchanges(
            "exchange.bind",
            MethodIds.ExchangeBind,
            MethodIds.ExchangeBindOk,
            destination,
            source,
            routingKey,
            arguments);

    public static MethodCall ExchangeUnbind(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments) =>
        BindExchanges(
            "exchange.unbind",
            MethodIds.ExchangeUnbind,
            MethodIds.ExchangeUnbindOk,
            destination,
            source,
            routingKey,
            arguments);

    private static MethodCall BindExchanges(
        string name,
        uint method,
        uint reply,
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments) =>
        new(
            name,
            method,
            reply,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(destination);
                writer.WriteShortString(source);
                writer.WriteShortString(routingKey);
                writer.WriteBits(false);
                FieldTableWriter.WriteTable(writer, arguments);
            });
}
