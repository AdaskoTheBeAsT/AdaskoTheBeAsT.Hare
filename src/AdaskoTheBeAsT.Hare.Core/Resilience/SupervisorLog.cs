using System;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Core.Resilience;

internal static partial class SupervisorLog
{
    [LoggerMessage(
        EventId = 100,
        Level = LogLevel.Warning,
        Message = "Connection attempt or connection failed ({Failures} in a row). Trying again in {Delay}.")]
    public static partial void Retrying(
        ILogger logger,
        int failures,
        TimeSpan delay,
        Exception error);

    [LoggerMessage(
        EventId = 101,
        Level = LogLevel.Error,
        Message = "Connecting failed for good after {Failures} failures in a row.")]
    public static partial void GaveUp(
        ILogger logger,
        int failures,
        Exception error);
}
