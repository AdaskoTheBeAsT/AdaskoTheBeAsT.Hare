using System;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>What the producers and consumers of one client share.</summary>
internal sealed record StreamEntityContext(
    StreamClientOptions Options,
    IStreamLocator Locator,
    StreamConnectionPool ProducerConnections,
    StreamConnectionPool ConsumerConnections,
    CompressionCodecs Codecs,
    HareMetrics Metrics,
    ILogger Logger,
    TimeProvider TimeProvider);
