using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;

namespace AdaskoTheBeAsT.Hare.Core.Diagnostics;

/// <summary>The counters of one client.</summary>
public sealed class HareMetrics : IDisposable
{
    private readonly Meter _meter;
    private readonly bool _ownsMeter;
    private readonly KeyValuePair<string, object?> _protocol;
    private readonly UpDownCounter<long> _connectionsOpen;
    private readonly Counter<long> _connectionsLost;
    private readonly Counter<long> _messagesPublished;
    private readonly Counter<long> _messagesConfirmed;
    private readonly Counter<long> _messagesRejected;
    private readonly Counter<long> _messagesConsumed;
    private readonly Counter<long> _handlerErrors;

    /// <summary>Creates the counters.</summary>
    /// <param name="protocol">The value of <see cref="HareDiagnosticNames.ProtocolTag"/>.</param>
    /// <param name="meterFactory">The factory of the dependency injection container, if there is one.</param>
    public HareMetrics(
        string protocol,
        IMeterFactory? meterFactory = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(protocol);
        _protocol = new KeyValuePair<string, object?>(HareDiagnosticNames.ProtocolTag, protocol);
        _ownsMeter = meterFactory is null;
        _meter = meterFactory is null
            ? new Meter(HareDiagnosticNames.MeterName)
            : meterFactory.Create(HareDiagnosticNames.MeterName);
        _connectionsOpen = _meter.CreateUpDownCounter<long>(HareDiagnosticNames.ConnectionsOpen);
        _connectionsLost = _meter.CreateCounter<long>(HareDiagnosticNames.ConnectionsLost);
        _messagesPublished = _meter.CreateCounter<long>(HareDiagnosticNames.MessagesPublished);
        _messagesConfirmed = _meter.CreateCounter<long>(HareDiagnosticNames.MessagesConfirmed);
        _messagesRejected = _meter.CreateCounter<long>(HareDiagnosticNames.MessagesRejected);
        _messagesConsumed = _meter.CreateCounter<long>(HareDiagnosticNames.MessagesConsumed);
        _handlerErrors = _meter.CreateCounter<long>(HareDiagnosticNames.HandlerErrors);
    }

    public void ConnectionOpened() => _connectionsOpen.Add(1, _protocol);

    /// <summary>Records the end of a connection that was reported to <see cref="ConnectionOpened"/>.</summary>
    public void ConnectionClosed(bool isClientInitiated)
    {
        _connectionsOpen.Add(-1, _protocol);
        if (!isClientInitiated)
        {
            _connectionsLost.Add(1, _protocol);
        }
    }

    public void Published(int count = 1) => _messagesPublished.Add(count, _protocol);

    public void Confirmed(int count = 1) => _messagesConfirmed.Add(count, _protocol);

    public void Rejected(int count = 1) => _messagesRejected.Add(count, _protocol);

    public void Consumed(int count = 1) => _messagesConsumed.Add(count, _protocol);

    public void HandlerFailed() => _handlerErrors.Add(1, _protocol);

    public void Dispose()
    {
        // A meter from a factory belongs to the factory.
        if (_ownsMeter)
        {
            _meter.Dispose();
        }
    }
}
