using System;
using AdaskoTheBeAsT.Hare.Core.Transport;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>The log messages of the library.</summary>
internal static partial class AmqpLog
{
    [LoggerMessage(400, LogLevel.Information, "Connected to {Endpoint}.")]
    public static partial void Connected(
        ILogger logger,
        HareEndpoint endpoint);

    [LoggerMessage(401, LogLevel.Information, "The connection to {Endpoint} ended: {Reason}")]
    public static partial void Disconnected(
        ILogger logger,
        HareEndpoint endpoint,
        string reason);

    [LoggerMessage(402, LogLevel.Warning, "Connecting to {Endpoint} failed.")]
    public static partial void ConnectFailed(
        ILogger logger,
        HareEndpoint endpoint,
        Exception exception);

    [LoggerMessage(403, LogLevel.Error, "The message handler for queue {Queue} failed.")]
    public static partial void HandlerFailed(
        ILogger logger,
        string queue,
        Exception exception);

    [LoggerMessage(
        404,
        LogLevel.Error,
        "A message handler for queue {Queue} did not stop when its token was canceled.")]
    public static partial void HandlerIgnoredCancellation(
        ILogger logger,
        string queue);

    [LoggerMessage(405, LogLevel.Error, "The consumer for queue {Queue} stopped and will not try again.")]
    public static partial void ConsumerStopped(
        ILogger logger,
        string queue,
        Exception exception);

    [LoggerMessage(406, LogLevel.Error, "The active state callback for queue {Queue} failed.")]
    public static partial void ActiveCallbackFailed(
        ILogger logger,
        string queue,
        Exception exception);

    [LoggerMessage(407, LogLevel.Error, "The publisher for {Address} could not attach. Waiting messages fail.")]
    public static partial void PublisherStopped(
        ILogger logger,
        string address,
        Exception exception);

    [LoggerMessage(408, LogLevel.Warning, "The broker did not confirm the end of session {Channel} in time.")]
    public static partial void EndNotAnswered(
        ILogger logger,
        ushort channel);

    [LoggerMessage(
        409,
        LogLevel.Warning,
        "The publisher for {Address} was closed before the broker answered all messages.")]
    public static partial void PublisherNotDrained(
        ILogger logger,
        string address);

    [LoggerMessage(
        410,
        LogLevel.Warning,
        "The broker took back a message of queue {Queue}, because it was not settled within the consumer timeout.")]
    public static partial void MessageTimedOut(
        ILogger logger,
        string queue);

    [LoggerMessage(
        411,
        LogLevel.Error,
        "The requester for {Address} could not attach.")]
    public static partial void RequesterStopped(
        ILogger logger,
        string address,
        Exception exception);
}
