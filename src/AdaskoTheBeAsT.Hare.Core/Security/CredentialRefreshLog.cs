using System;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Core.Security;

internal static partial class CredentialRefreshLog
{
    [LoggerMessage(
        EventId = 110,
        Level = LogLevel.Debug,
        Message = "The broker accepted refreshed credentials.")]
    public static partial void Refreshed(ILogger logger);

    [LoggerMessage(
        EventId = 111,
        Level = LogLevel.Warning,
        Message = "Refreshing the credentials failed. Trying again in {Delay}.")]
    public static partial void Failed(
        ILogger logger,
        TimeSpan delay,
        Exception error);
}
