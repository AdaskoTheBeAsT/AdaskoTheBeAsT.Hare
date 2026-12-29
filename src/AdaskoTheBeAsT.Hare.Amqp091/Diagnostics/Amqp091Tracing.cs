using System;
using System.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;

namespace AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;

internal static class Amqp091Tracing
{
    public const string Protocol = "amqp091";

    public static Activity? StartPublish(in Amqp091OutgoingMessage message) =>
        HareTracing.StartPublish(
            Protocol,
            message.Exchange,
            message.RoutingKey,
            message.Body.Length,
            batchCount: null,
            message.Properties?.MessageId,
            message.Properties?.CorrelationId);

    public static Activity? StartPublishBatch(ReadOnlySpan<Amqp091OutgoingMessage> messages)
    {
        if (messages.IsEmpty)
        {
            return null;
        }

        var first = messages[0];
        var destination = first.Exchange;
        var routingKey = messages.Length == 1 ? first.RoutingKey : null;
        for (var i = 1; i < messages.Length; i++)
        {
            if (!string.Equals(messages[i].Exchange, destination, StringComparison.Ordinal))
            {
                destination = string.Empty;
                break;
            }
        }

        return HareTracing.StartPublish(
            Protocol,
            destination,
            routingKey,
            bodySize: messages.Length == 1 ? first.Body.Length : null,
            batchCount: messages.Length,
            messageId: messages.Length == 1 ? first.Properties?.MessageId : null,
            conversationId: messages.Length == 1 ? first.Properties?.CorrelationId : null);
    }

    public static Amqp091OutgoingMessage WithTraceContext(
        Activity? activity,
        in Amqp091OutgoingMessage message)
    {
        if (activity?.Id is not { Length: > 0 })
        {
            return message;
        }

        var properties = CloneWithTraceHeaders(activity, message.Properties);
        return new Amqp091OutgoingMessage(
            message.Exchange,
            message.RoutingKey,
            message.Body,
            properties,
            message.Mandatory);
    }

    public static ReadOnlyMemory<Amqp091OutgoingMessage> WithTraceContext(
        Activity? activity,
        ReadOnlyMemory<Amqp091OutgoingMessage> messages)
    {
        if (activity?.Id is not { Length: > 0 }
            || messages.IsEmpty)
        {
            return messages;
        }

        var span = messages.Span;
        var copy = new Amqp091OutgoingMessage[span.Length];
        for (var i = 0; i < span.Length; i++)
        {
            copy[i] = WithTraceContext(activity, in span[i]);
        }

        return copy;
    }

    public static Activity? StartProcess(
        string queue,
        Amqp091Delivery delivery)
    {
        var properties = delivery.Properties;
        var parentContext = HareTracing.ExtractTraceContext(properties.Headers);
        return HareTracing.StartProcess(
            Protocol,
            queue,
            parentContext,
            delivery.RoutingKey,
            delivery.Body.Length,
            properties.MessageId,
            properties.CorrelationId);
    }

    private static Amqp091Properties CloneWithTraceHeaders(
        Activity activity,
        Amqp091Properties? source)
    {
        var headers = HareTracing.InjectTraceContext(activity, source?.Headers);
        if (source is null)
        {
            return new Amqp091Properties
            {
                Headers = headers,
            };
        }

        return new Amqp091Properties
        {
            ContentType = source.ContentType,
            ContentEncoding = source.ContentEncoding,
            Headers = headers,
            DeliveryMode = source.DeliveryMode,
            Priority = source.Priority,
            CorrelationId = source.CorrelationId,
            ReplyTo = source.ReplyTo,
            Expiration = source.Expiration,
            MessageId = source.MessageId,
            UnixTimestamp = source.UnixTimestamp,
            Type = source.Type,
            UserId = source.UserId,
            AppId = source.AppId,
            ClusterId = source.ClusterId,
        };
    }
}
