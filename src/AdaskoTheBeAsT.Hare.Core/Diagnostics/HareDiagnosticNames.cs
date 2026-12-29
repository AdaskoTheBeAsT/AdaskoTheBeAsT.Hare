namespace AdaskoTheBeAsT.Hare.Core.Diagnostics;

/// <summary>The names to subscribe to in OpenTelemetry, <see cref="System.Diagnostics.ActivityListener"/> or <c>dotnet-counters</c>.</summary>
public static class HareDiagnosticNames
{
    public const string MeterName = "AdaskoTheBeAsT.Hare";

    /// <summary>The <see cref="System.Diagnostics.ActivitySource"/> name emitted by all Hare clients.</summary>
    public const string ActivitySourceName = "AdaskoTheBeAsT.Hare";

    public const string ConnectionsOpen = "hare.connections.open";
    public const string ConnectionsLost = "hare.connections.lost";
    public const string MessagesPublished = "hare.messages.published";
    public const string MessagesConfirmed = "hare.messages.confirmed";
    public const string MessagesRejected = "hare.messages.rejected";
    public const string MessagesConsumed = "hare.messages.consumed";
    public const string HandlerErrors = "hare.handler.errors";

    /// <summary>The tag that every measurement and span carries: <c>streams</c>, <c>amqp</c> or <c>amqp091</c>.</summary>
    public const string ProtocolTag = "hare.protocol";

    public const string MessagingSystem = "messaging.system.name";
    public const string MessagingSystemRabbitMq = "rabbitmq";
    public const string MessagingOperationName = "messaging.operation.name";
    public const string MessagingOperationType = "messaging.operation.type";
    public const string MessagingDestinationName = "messaging.destination.name";
    public const string RabbitMqRoutingKey = "rabbitmq.destination.routing_key";
    public const string MessagingMessageId = "messaging.message.id";
    public const string MessagingConversationId = "messaging.message.conversation_id";
    public const string MessagingBodySize = "messaging.message.body.size";
    public const string MessagingBatchCount = "messaging.batch.message_count";
    public const string ErrorType = "error.type";

    public const string TraceParentHeader = "traceparent";
    public const string TraceStateHeader = "tracestate";
}
