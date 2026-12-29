using System;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Core.Diagnostics;

/// <summary>
/// Creates OpenTelemetry-compliant distributed tracing spans and propagates W3C Trace Context headers
/// (<c>traceparent</c>, <c>tracestate</c>) across Hare clients. Callers guard hot paths with <see cref="HasListeners"/>
/// so untraced messaging allocates nothing.
/// </summary>
public static class HareTracing
{
    /// <summary>Gets the shared <see cref="ActivitySource"/> used by all Hare clients.</summary>
    public static ActivitySource ActivitySource { get; } = new(HareDiagnosticNames.ActivitySourceName);

    /// <summary>Gets a value indicating whether at least one <see cref="ActivityListener"/> is subscribed.</summary>
    public static bool HasListeners => ActivitySource.HasListeners();

    /// <summary>Starts a producer span for publishing one message or a batch.</summary>
    public static Activity? StartPublish(
        string protocol,
        string destination,
        string? routingKey = null,
        int? bodySize = null,
        int? batchCount = null,
        string? messageId = null,
        string? conversationId = null)
    {
        var name = string.IsNullOrEmpty(destination) ? "publish" : $"publish {destination}";
        var activity = ActivitySource.StartActivity(name, ActivityKind.Producer);
        if (activity?.IsAllDataRequested != true)
        {
            return activity;
        }

        SetCommonTags(
            activity,
            protocol,
            "publish",
            "send",
            destination,
            routingKey,
            bodySize,
            messageId,
            conversationId);
        if (batchCount is > 1)
        {
            activity.SetTag(HareDiagnosticNames.MessagingBatchCount, batchCount.Value);
        }

        return activity;
    }

    /// <summary>Starts a consumer span for processing a received message.</summary>
    public static Activity? StartProcess(
        string protocol,
        string destination,
        ActivityContext parentContext = default,
        string? routingKey = null,
        int? bodySize = null,
        string? messageId = null,
        string? conversationId = null)
    {
        var name = string.IsNullOrEmpty(destination) ? "process" : $"process {destination}";
        var activity = parentContext == default
            ? ActivitySource.StartActivity(name, ActivityKind.Consumer)
            : ActivitySource.StartActivity(name, ActivityKind.Consumer, parentContext);
        if (activity?.IsAllDataRequested != true)
        {
            return activity;
        }

        SetCommonTags(
            activity,
            protocol,
            "process",
            "process",
            destination,
            routingKey,
            bodySize,
            messageId,
            conversationId);
        return activity;
    }

    /// <summary>Marks a span as failed with OpenTelemetry error status and <c>error.type</c>.</summary>
    public static void RecordError(
        Activity? activity,
        Exception exception)
    {
        if (activity is null)
        {
            return;
        }

        ArgumentNullException.ThrowIfNull(exception);
        activity.SetStatus(ActivityStatusCode.Error, exception.Message);
        if (activity.IsAllDataRequested)
        {
            activity.SetTag(HareDiagnosticNames.ErrorType, exception.GetType().FullName);
        }
    }

    /// <summary>
    /// Returns a copy of <paramref name="existingHeaders"/> containing the W3C trace headers of
    /// <paramref name="activity"/> without mutating the caller's map. Existing trace headers are preserved.
    /// </summary>
    public static AmqpMap InjectTraceContext(
        Activity? activity,
        AmqpMap? existingHeaders)
    {
        var headers = new AmqpMap();
        if (existingHeaders is not null)
        {
            foreach (var (key, value) in existingHeaders)
            {
                headers.Add(key, value);
            }
        }

        if (activity?.Id is not { Length: > 0 } traceParent)
        {
            return headers;
        }

        if (!headers.TryGetValue(HareDiagnosticNames.TraceParentHeader, out _))
        {
            headers[HareDiagnosticNames.TraceParentHeader] = traceParent;
            if (activity.TraceStateString is { Length: > 0 } traceState
                && !headers.TryGetValue(HareDiagnosticNames.TraceStateHeader, out _))
            {
                headers[HareDiagnosticNames.TraceStateHeader] = traceState;
            }
        }

        return headers;
    }

    /// <summary>
    /// Returns a shallow copy of <paramref name="message"/> whose application properties carry the W3C trace headers of
    /// <paramref name="activity"/>, leaving the caller's instance unchanged.
    /// </summary>
    public static AmqpMessage WithTraceContext(
        Activity? activity,
        AmqpMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (activity?.Id is not { Length: > 0 })
        {
            return message;
        }

        var clone = new AmqpMessage
        {
            Header = message.Header,
            DeliveryAnnotations = message.DeliveryAnnotations,
            MessageAnnotations = message.MessageAnnotations,
            Properties = message.Properties,
            ApplicationProperties = InjectTraceContext(activity, message.ApplicationProperties),
        };
        if (message.BodyKind == AmqpBodyKind.Value)
        {
            clone.ValueBody = message.ValueBody;
        }
        else
        {
            clone.Body = message.Body;
        }

        return clone;
    }

    /// <summary>Creates an <see cref="AmqpMessage"/> with <paramref name="body"/> and W3C trace headers.</summary>
    public static AmqpMessage CreateTracedMessage(
        Activity? activity,
        ReadOnlyMemory<byte> body) =>
        new(body)
        {
            ApplicationProperties = InjectTraceContext(activity, existingHeaders: null),
        };

    /// <summary>Extracts a remote <see cref="ActivityContext"/> from an <see cref="AmqpMap"/> of headers.</summary>
    public static ActivityContext ExtractTraceContext(AmqpMap? headers)
    {
        if (headers is null
            || headers.Count == 0)
        {
            return default;
        }

        var traceParent = TryReadHeaderText(headers, HareDiagnosticNames.TraceParentHeader);
        if (string.IsNullOrEmpty(traceParent))
        {
            return default;
        }

        var traceState = TryReadHeaderText(headers, HareDiagnosticNames.TraceStateHeader);
        return ActivityContext.TryParse(traceParent, traceState, isRemote: true, out var context)
            ? context
            : default;
    }

    /// <summary>Extracts a remote <see cref="ActivityContext"/> from an <see cref="AmqpMessageView"/>.</summary>
    public static ActivityContext ExtractTraceContext(in AmqpMessageView message)
    {
        if (!message.TryGetApplicationProperty("traceparent"u8, out var parentValue)
            || !TryConvertToText(parentValue, out var traceParent)
            || string.IsNullOrEmpty(traceParent))
        {
            return default;
        }

        string? traceState = null;
        if (message.TryGetApplicationProperty("tracestate"u8, out var stateValue))
        {
            _ = TryConvertToText(stateValue, out traceState);
        }

        return ActivityContext.TryParse(traceParent, traceState, isRemote: true, out var context)
            ? context
            : default;
    }

    /// <summary>Formats an AMQP message id or correlation id value as text for a span attribute.</summary>
    public static string? FormatIdentifier(AmqpValue value) =>
        value.Kind switch
        {
            AmqpValueKind.Null => null,
            AmqpValueKind.String or AmqpValueKind.Symbol => value.AsString(),
            AmqpValueKind.Guid => value.AsGuid().ToString("D"),
            AmqpValueKind.UInt64 => value.AsUInt64().ToString(CultureInfo.InvariantCulture),
            AmqpValueKind.Binary => Convert.ToHexStringLower(value.AsBinary().Span),
            _ => value.ToString(),
        };

#pragma warning disable S107 // Internal tracing helper passes OpenTelemetry tag fields directly without allocating a wrapper.
    private static void SetCommonTags(
        Activity activity,
        string protocol,
        string operationName,
        string operationType,
        string destination,
        string? routingKey,
        int? bodySize,
        string? messageId,
        string? conversationId)
#pragma warning restore S107
    {
        activity.SetTag(HareDiagnosticNames.MessagingSystem, HareDiagnosticNames.MessagingSystemRabbitMq);
        activity.SetTag(HareDiagnosticNames.MessagingOperationName, operationName);
        activity.SetTag(HareDiagnosticNames.MessagingOperationType, operationType);
        activity.SetTag(HareDiagnosticNames.ProtocolTag, protocol);
        if (!string.IsNullOrEmpty(destination))
        {
            activity.SetTag(HareDiagnosticNames.MessagingDestinationName, destination);
        }

        if (!string.IsNullOrEmpty(routingKey))
        {
            activity.SetTag(HareDiagnosticNames.RabbitMqRoutingKey, routingKey);
        }

        if (bodySize is { } size)
        {
            activity.SetTag(HareDiagnosticNames.MessagingBodySize, size);
        }

        if (!string.IsNullOrEmpty(messageId))
        {
            activity.SetTag(HareDiagnosticNames.MessagingMessageId, messageId);
        }

        if (!string.IsNullOrEmpty(conversationId))
        {
            activity.SetTag(HareDiagnosticNames.MessagingConversationId, conversationId);
        }
    }

    private static string? TryReadHeaderText(
        AmqpMap headers,
        string key) =>
        headers.TryGetValue(key, out var value) && TryConvertToText(value, out var text)
            ? text
            : null;

    private static bool TryConvertToText(
        AmqpValue value,
        out string? text)
    {
        if (value.TryGetString(out var str))
        {
            text = str;
            return true;
        }

        if (value.Kind == AmqpValueKind.Binary)
        {
            text = Encoding.UTF8.GetString(value.AsBinary().Span);
            return true;
        }

        text = null;
        return false;
    }
}
