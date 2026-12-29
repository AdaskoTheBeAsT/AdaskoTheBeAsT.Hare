using System;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>What all parts of one client share.</summary>
internal sealed class ClientContext
{
    public ClientContext(
        AmqpClientOptions options,
        TimeProvider timeProvider,
        ILogger logger,
        HareMetrics metrics)
    {
        Options = options;
        TimeProvider = timeProvider;
        Logger = logger;
        Metrics = metrics;
    }

    public AmqpClientOptions Options { get; }

    public TimeProvider TimeProvider { get; }

    public ILogger Logger { get; }

    public HareMetrics Metrics { get; }
}
