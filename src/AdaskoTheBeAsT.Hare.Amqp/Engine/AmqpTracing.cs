using System;
using System.Collections.Generic;
using System.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

internal static class AmqpTracing
{
    public const string Protocol = "amqp";

    public static Activity? StartPublishBody(
        AmqpAddress? linkAddress,
        int bodySize) =>
        HareTracing.StartPublish(
            Protocol,
            linkAddress?.ToString() ?? string.Empty,
            routingKey: null,
            bodySize);

    public static Activity? StartPublishMessage(
        AmqpAddress? linkAddress,
        AmqpMessage message)
    {
        var properties = message.Properties;
        var destination = linkAddress?.ToString() ?? properties?.To ?? string.Empty;
        var bodySize = message.BodyKind == AmqpBodyKind.Data ? message.Body.Length : (int?)null;
        return HareTracing.StartPublish(
            Protocol,
            destination,
            routingKey: null,
            bodySize,
            batchCount: null,
            properties is null ? null : HareTracing.FormatIdentifier(properties.MessageId),
            properties is null ? null : HareTracing.FormatIdentifier(properties.CorrelationId));
    }

    public static Activity? StartPublishBatch(
        AmqpAddress? linkAddress,
        int count) =>
        count == 0
            ? null
            : HareTracing.StartPublish(
                Protocol,
                linkAddress?.ToString() ?? string.Empty,
                routingKey: null,
                bodySize: null,
                batchCount: count);

    public static AmqpMessage[] WithTraceContext(
        Activity? activity,
        IReadOnlyList<ReadOnlyMemory<byte>> bodies)
    {
        var result = new AmqpMessage[bodies.Count];
        for (var i = 0; i < bodies.Count; i++)
        {
            result[i] = HareTracing.CreateTracedMessage(activity, bodies[i]);
        }

        return result;
    }

    public static IReadOnlyList<AmqpMessage> WithTraceContext(
        Activity? activity,
        IReadOnlyList<AmqpMessage> messages)
    {
        if (activity?.Id is not { Length: > 0 }
            || messages.Count == 0)
        {
            return messages;
        }

        var result = new AmqpMessage[messages.Count];
        for (var i = 0; i < messages.Count; i++)
        {
            result[i] = HareTracing.WithTraceContext(activity, messages[i]);
        }

        return result;
    }

    public static Activity? StartProcess(
        string queue,
        AmqpDelivery delivery)
    {
        var message = delivery.Message;
        var parentContext = HareTracing.ExtractTraceContext(in message);
        var properties = message.GetProperties();
        var bodySize = message.BodyKind == AmqpBodyKind.Data ? message.Body.Length : (int?)null;
        return HareTracing.StartProcess(
            Protocol,
            queue,
            parentContext,
            routingKey: null,
            bodySize,
            properties is null ? null : HareTracing.FormatIdentifier(properties.MessageId),
            properties is null ? null : HareTracing.FormatIdentifier(properties.CorrelationId));
    }
}
