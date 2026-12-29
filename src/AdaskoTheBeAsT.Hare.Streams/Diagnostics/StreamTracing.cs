using System;
using System.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;

namespace AdaskoTheBeAsT.Hare.Streams.Diagnostics;

internal static class StreamTracing
{
    public const string Protocol = "streams";

    public static Activity? StartPublish(
        string stream,
        in StreamOutgoingMessage message) =>
        HareTracing.StartPublish(
            Protocol,
            stream,
            routingKey: null,
            message.BodyLength,
            batchCount: null,
            message.MessageIdText,
            message.ConversationIdText);

    public static Activity? StartPublishBatch(
        string stream,
        int count) =>
        count == 0
            ? null
            : HareTracing.StartPublish(
                Protocol,
                stream,
                routingKey: null,
                bodySize: null,
                batchCount: count);

    public static ReadOnlyMemory<StreamOutgoingMessage> WithTraceContext(
        Activity? activity,
        ReadOnlyMemory<ReadOnlyMemory<byte>> bodies)
    {
        var span = bodies.Span;
        var result = new StreamOutgoingMessage[span.Length];
        for (var i = 0; i < span.Length; i++)
        {
            result[i] = new StreamOutgoingMessage(HareTracing.CreateTracedMessage(activity, span[i]));
        }

        return result;
    }

    public static ReadOnlyMemory<StreamOutgoingMessage> WithTraceContext(
        Activity? activity,
        ReadOnlyMemory<StreamOutgoingMessage> messages)
    {
        if (activity?.Id is not { Length: > 0 }
            || messages.IsEmpty)
        {
            return messages;
        }

        var span = messages.Span;
        var result = new StreamOutgoingMessage[span.Length];
        for (var i = 0; i < span.Length; i++)
        {
            result[i] = span[i].WithTraceContext(activity);
        }

        return result;
    }

    public static Activity? StartProcess(
        string stream,
        StreamDelivery delivery)
    {
        var message = delivery.Message;
        var parentContext = HareTracing.ExtractTraceContext(in message);
        var properties = message.GetProperties();
        var bodySize = message.BodyKind == Core.Messages.AmqpBodyKind.Data ? message.Body.Length : (int?)null;
        return HareTracing.StartProcess(
            Protocol,
            stream,
            parentContext,
            routingKey: null,
            bodySize,
            properties is null ? null : HareTracing.FormatIdentifier(properties.MessageId),
            properties is null ? null : HareTracing.FormatIdentifier(properties.CorrelationId));
    }
}
