using System;
using AdaskoTheBeAsT.Hare.Core.Transport;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;

internal static partial class Amqp091Log
{
    [LoggerMessage(EventId = 200, Level = LogLevel.Information, Message = "Connected to {Endpoint}.")]
    public static partial void Connected(
        ILogger logger,
        HareEndpoint endpoint);

    [LoggerMessage(EventId = 201, Level = LogLevel.Information, Message = "The connection to {Endpoint} was closed.")]
    public static partial void ConnectionClosed(
        ILogger logger,
        HareEndpoint endpoint);

    [LoggerMessage(
        EventId = 202,
        Level = LogLevel.Warning,
        Message = "The connection to {Endpoint} was lost: {Reason}")]
    public static partial void ConnectionLost(
        ILogger logger,
        HareEndpoint endpoint,
        string reason);

    [LoggerMessage(EventId = 203, Level = LogLevel.Warning, Message = "{Endpoint}: {Error}")]
    public static partial void ConnectionClosedByBroker(
        ILogger logger,
        HareEndpoint endpoint,
        string error);

    [LoggerMessage(
        EventId = 204,
        Level = LogLevel.Warning,
        Message = "The broker at {Endpoint} accepts no messages for now: {Reason}")]
    public static partial void ConnectionBlocked(
        ILogger logger,
        HareEndpoint endpoint,
        string reason);

    [LoggerMessage(
        EventId = 205,
        Level = LogLevel.Information,
        Message = "The broker at {Endpoint} accepts messages again.")]
    public static partial void ConnectionUnblocked(
        ILogger logger,
        HareEndpoint endpoint);

    [LoggerMessage(
        EventId = 206,
        Level = LogLevel.Warning,
        Message = "Connecting to {Endpoint} failed. Trying the next endpoint.")]
    public static partial void EndpointFailed(
        ILogger logger,
        HareEndpoint endpoint,
        Exception error);

    [LoggerMessage(EventId = 210, Level = LogLevel.Warning, Message = "Channel {Channel}: {Error}")]
    public static partial void ChannelClosedByBroker(
        ILogger logger,
        int channel,
        string error);

    [LoggerMessage(
        EventId = 211,
        Level = LogLevel.Warning,
        Message = "The broker did not confirm that channel {Channel} is closed. Its number stays in use.")]
    public static partial void ChannelCloseUnconfirmed(
        ILogger logger,
        int channel);

    [LoggerMessage(
        EventId = 212,
        Level = LogLevel.Warning,
        Message = "The broker returned a message for exchange '{Exchange}' and routing key '{RoutingKey}': {Error}")]
    public static partial void MessageReturned(
        ILogger logger,
        string exchange,
        string routingKey,
        string error);

    [LoggerMessage(
        EventId = 213,
        Level = LogLevel.Warning,
        Message = "The broker delivered a message for the unknown consumer '{ConsumerTag}'.")]
    public static partial void UnknownConsumer(
        ILogger logger,
        string consumerTag);

    [LoggerMessage(
        EventId = 214,
        Level = LogLevel.Warning,
        Message =
            "A message arrived after its basic.get had timed out. It was fetched without acknowledgement and is lost.")]
    public static partial void LateMessageLost(ILogger logger);

    [LoggerMessage(
        EventId = 220,
        Level = LogLevel.Error,
        Message = "The handler of consumer '{ConsumerTag}' failed for a message with routing key '{RoutingKey}'.")]
    public static partial void HandlerFailed(
        ILogger logger,
        string consumerTag,
        string routingKey,
        Exception error);

    [LoggerMessage(
        EventId = 221,
        Level = LogLevel.Error,
        Message = "The handler of consumer '{ConsumerTag}' ignores its cancellation token and is still running.")]
    public static partial void HandlerAbandoned(
        ILogger logger,
        string consumerTag);

    [LoggerMessage(
        EventId = 222,
        Level = LogLevel.Warning,
        Message = "The broker canceled consumer '{ConsumerTag}'. The queue may be gone.")]
    public static partial void ConsumerCanceledByBroker(
        ILogger logger,
        string consumerTag);

    [LoggerMessage(
        EventId = 223,
        Level = LogLevel.Warning,
        Message = "The consumer of queue '{Queue}' was interrupted. Subscribing again in {Delay}.")]
    public static partial void Resubscribing(
        ILogger logger,
        string queue,
        TimeSpan delay,
        Exception error);

    [LoggerMessage(
        EventId = 224,
        Level = LogLevel.Error,
        Message = "The consumer of queue '{Queue}' gave up.")]
    public static partial void ConsumerGaveUp(
        ILogger logger,
        string queue,
        Exception error);
}
