using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Diagnostics;

public sealed class HareMetricsTest
{
    [Fact]
    public void EveryCounterIsReportedWithItsProtocol()
    {
        var totals = new Dictionary<string, long>(StringComparer.Ordinal);
        using var listener = CreateListener("metrics-test", totals);
        using var metrics = new HareMetrics("metrics-test");

        metrics.ConnectionOpened();
        metrics.ConnectionOpened();
        metrics.ConnectionClosed(isClientInitiated: true);
        metrics.ConnectionClosed(isClientInitiated: false);
        metrics.Published(3);
        metrics.Confirmed(2);
        metrics.Rejected();
        metrics.Consumed();
        metrics.HandlerFailed();

        totals.Should()
            .BeEquivalentTo(
                new Dictionary<string, long>(StringComparer.Ordinal)
                {
                    [HareDiagnosticNames.ConnectionsOpen] = 0,
                    [HareDiagnosticNames.ConnectionsLost] = 1,
                    [HareDiagnosticNames.MessagesPublished] = 3,
                    [HareDiagnosticNames.MessagesConfirmed] = 2,
                    [HareDiagnosticNames.MessagesRejected] = 1,
                    [HareDiagnosticNames.MessagesConsumed] = 1,
                    [HareDiagnosticNames.HandlerErrors] = 1,
                });
    }

    private static MeterListener CreateListener(
        string protocol,
        Dictionary<string, long> totals)
    {
        var listener = new MeterListener
        {
            InstrumentPublished = static (
                instrument,
                listener) =>
            {
                if (string.Equals(instrument.Meter.Name, HareDiagnosticNames.MeterName, StringComparison.Ordinal))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((
            instrument,
            value,
            tags,
            _) =>
        {
            if (tags.Length == 1
                && string.Equals(tags[0].Key, HareDiagnosticNames.ProtocolTag, StringComparison.Ordinal)
                && string.Equals(tags[0].Value as string, protocol, StringComparison.Ordinal))
            {
                totals[instrument.Name] = totals.GetValueOrDefault(instrument.Name) + value;
            }
        });
        listener.Start();
        return listener;
    }
}
