using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Diagnostics;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Consuming;

/// <summary>The state of one consumer that outlives its connections.</summary>
internal sealed class ConsumerSession : IDisposable
{
    private const string NameProperty = "name";

    private readonly StreamConsumerOptions _options;
    private readonly string? _superStream;
    private readonly ILogger _logger;
    private bool _hasWarned;

    public ConsumerSession(
        StreamConsumerOptions options,
        string? superStream,
        ILogger logger,
        TimeProvider timeProvider)
    {
        _options = options;
        _superStream = superStream;
        _logger = logger;
        Queue = new DeliveryQueue(Credit, startsActive: !options.SingleActiveConsumer);
        Tracker = options.Tracking == StreamOffsetTracking.None ? null : new OffsetTracker(options, timeProvider);
    }

    public DeliveryQueue Queue { get; }

    public ConsumerPosition Position { get; } = new();

    public OffsetTracker? Tracker { get; }

    public ushort Credit => (ushort)_options.InitialCredit;

    public bool IsSingleActive => _options.SingleActiveConsumer;

    /// <summary>
    /// Finds out where to continue. A place such as "next" is resolved to an offset the first time, because it would mean
    /// another place after a reconnect.
    /// </summary>
    public async Task<StreamOffset> GetStartAsync(
        StreamConnection connection,
        CancellationToken cancellationToken)
    {
        if (Tracker is not null
            && await Tracker.LoadAsync(connection, cancellationToken).ConfigureAwait(false) is { } stored)
        {
            Position.AdvanceTo(stored + 1);
        }

        if (Position.Next is null)
        {
            await ResolveConfiguredOffsetAsync(connection, cancellationToken).ConfigureAwait(false);
        }

        return Position.Next is { } next ? StreamOffset.At(next) : _options.Offset;
    }

    /// <summary>Returns the settings of the subscription, after a check that the broker knows them.</summary>
    public IReadOnlyCollection<KeyValuePair<string, string>> GetProperties(BrokerCapabilities capabilities)
    {
        var properties = new Dictionary<string, string>(StringComparer.Ordinal);
        if (_options.Name is { } reference)
        {
            properties[NameProperty] = reference;
        }

        if (_options.SingleActiveConsumer)
        {
            properties["single-active-consumer"] = "true";
            if (_superStream is not null)
            {
                properties["super-stream"] = _superStream;
            }
        }

        if (_options.Filter is { } filter)
        {
            if (!capabilities.SupportsFiltering)
            {
                throw new BrokerException(
                    $"RabbitMQ {capabilities.BrokerVersion} does not support filters. They need version 3.13.");
            }

            for (var i = 0; i < filter.Values.Count; i++)
            {
                properties[string.Create(CultureInfo.InvariantCulture, $"filter.{i}")] = filter.Values[i];
            }

            properties["match-unfiltered"] = filter.MatchUnfiltered ? "true" : "false";
        }

        return properties;
    }

    public void Dispose() => Tracker?.Dispose();

    private async Task ResolveConfiguredOffsetAsync(
        StreamConnection connection,
        CancellationToken cancellationToken)
    {
        var offset = _options.Offset;
        if (offset.Kind == StreamOffsetKind.Offset)
        {
            Position.AdvanceTo(offset.Value);
            return;
        }

        // Until a message was handled, "first" means the right place also after a reconnect.
        if (offset.Kind == StreamOffsetKind.First)
        {
            return;
        }

        if (connection.Capabilities.SupportsOffsetResolution)
        {
            var resolved = await connection
                .ResolveOffsetAsync(_options.Stream, offset, cancellationToken)
                .ConfigureAwait(false);
            if (resolved is { } next)
            {
                Position.AdvanceTo(next);
            }
        }
        else if (!_hasWarned)
        {
            _hasWarned = true;
            StreamLog.OffsetNotResolved(_logger, _options.Stream, offset, connection.Capabilities.BrokerVersion);
        }
    }
}
