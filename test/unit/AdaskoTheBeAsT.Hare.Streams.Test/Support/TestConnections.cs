using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using Microsoft.Extensions.Logging.Abstractions;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Opens connections without a client around them.</summary>
internal static class TestConnections
{
    public static StreamConnector CreateConnector(
        StreamClientOptions options,
        TimeProvider? time = null) =>
        new(options, new HareMetrics("streams"), NullLogger.Instance, time ?? TimeProvider.System);

    public static Task<StreamConnection> OpenAsync(
        TestBroker broker,
        Func<StreamClientOptions, StreamClientOptions>? change = null,
        TimeProvider? time = null)
    {
        var options = broker.CreateOptions();
        return CreateConnector(change?.Invoke(options) ?? options, time).ConnectAnyAsync(CancellationToken.None);
    }
}
