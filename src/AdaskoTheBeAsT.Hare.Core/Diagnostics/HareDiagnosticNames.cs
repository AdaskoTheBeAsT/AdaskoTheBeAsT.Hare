namespace AdaskoTheBeAsT.Hare.Core.Diagnostics;

/// <summary>The names to subscribe to in OpenTelemetry or <c>dotnet-counters</c>.</summary>
public static class HareDiagnosticNames
{
    public const string MeterName = "AdaskoTheBeAsT.Hare";

    public const string ConnectionsOpen = "hare.connections.open";
    public const string ConnectionsLost = "hare.connections.lost";
    public const string MessagesPublished = "hare.messages.published";
    public const string MessagesConfirmed = "hare.messages.confirmed";
    public const string MessagesRejected = "hare.messages.rejected";
    public const string MessagesConsumed = "hare.messages.consumed";
    public const string HandlerErrors = "hare.handler.errors";

    /// <summary>The tag that every measurement carries: <c>streams</c>, <c>amqp</c> or <c>amqp091</c>.</summary>
    public const string ProtocolTag = "hare.protocol";
}
