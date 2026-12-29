using System;
using AdaskoTheBeAsT.Hare.Core.Transport;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Diagnostics;

internal static partial class StreamLog
{
    [LoggerMessage(
        EventId = 300,
        Level = LogLevel.Information,
        Message = "Connected to {Endpoint}, RabbitMQ {BrokerVersion}.")]
    public static partial void Connected(
        ILogger logger,
        HareEndpoint endpoint,
        string brokerVersion);

    [LoggerMessage(EventId = 301, Level = LogLevel.Information, Message = "The connection to {Endpoint} ended.")]
    public static partial void Disconnected(
        ILogger logger,
        HareEndpoint endpoint,
        Exception reason);

    [LoggerMessage(EventId = 302, Level = LogLevel.Warning, Message = "Connecting to {Endpoint} failed.")]
    public static partial void ConnectFailed(
        ILogger logger,
        HareEndpoint endpoint,
        Exception error);

    [LoggerMessage(
        EventId = 303,
        Level = LogLevel.Debug,
        Message = "Ignored {Command} from {Endpoint}, because nobody waits for it.")]
    public static partial void Ignored(
        ILogger logger,
        string command,
        HareEndpoint endpoint);

    [LoggerMessage(
        EventId = 305,
        Level = LogLevel.Warning,
        Message =
            "RabbitMQ {BrokerVersion} cannot tell which offset '{Offset}' is in the stream '{Stream}'. If the connection is lost before the first message, messages can be skipped.")]
    public static partial void OffsetNotResolved(
        ILogger logger,
        string stream,
        StreamOffset offset,
        string brokerVersion);

    [LoggerMessage(
        EventId = 306,
        Level = LogLevel.Warning,
        Message = "Consuming the stream '{Stream}' from {Endpoint} failed. The next node is tried.")]
    public static partial void ReaderFailed(
        ILogger logger,
        string stream,
        HareEndpoint endpoint,
        Exception error);

    [LoggerMessage(
        EventId = 307,
        Level = LogLevel.Error,
        Message = "The handler for the stream '{Stream}' failed at the offset {Offset}.")]
    public static partial void HandlerFailed(
        ILogger logger,
        string stream,
        ulong offset,
        Exception error);

    [LoggerMessage(
        EventId = 308,
        Level = LogLevel.Warning,
        Message = "The handler for the stream '{Stream}' ignores its cancellation. The consumer is closed without it.")]
    public static partial void HandlerDoesNotEnd(
        ILogger logger,
        string stream);

    [LoggerMessage(
        EventId = 309,
        Level = LogLevel.Warning,
        Message = "The last offset of the consumer for the stream '{Stream}' could not be stored.")]
    public static partial void OffsetNotStored(
        ILogger logger,
        string stream,
        Exception error);

    [LoggerMessage(
        EventId = 310,
        Level = LogLevel.Information,
        Message = "Discovered {Count} new partition(s) for super stream '{SuperStream}'.")]
    public static partial void PartitionsDiscovered(
        ILogger logger,
        string superStream,
        int count);

    [LoggerMessage(
        EventId = 311,
        Level = LogLevel.Warning,
        Message = "Refreshing partitions of super stream '{SuperStream}' failed.")]
    public static partial void PartitionRefreshFailed(
        ILogger logger,
        string superStream,
        Exception error);
}
