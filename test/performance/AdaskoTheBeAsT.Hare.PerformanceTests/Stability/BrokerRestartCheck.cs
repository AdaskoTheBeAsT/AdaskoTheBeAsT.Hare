using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>Restarts the broker while a consumer is idle. The time to recover starts when the broker is back.</summary>
internal sealed class BrokerRestartCheck : IStabilityCheck
{
    /// <summary>
    /// A stream can be unavailable for a moment after the restart. The official client, which sends the marker, then waits
    /// ten seconds for its own timeout.
    /// </summary>
    private static readonly TimeSpan MarkerLimit = TimeSpan.FromSeconds(2);

    public string Name => "BrokerRestart";

    public int MessageCount => 1;

    /// <summary>Gets a value indicating whether duplicates are correct. The marker may be sent again.</summary>
    public bool AllowsDuplicates => true;

    public async Task RunAsync(CheckContext context)
    {
        context.Phase = "restart the broker";
        await context.Broker.RunCtlAsync("stop_app").WaitAsync(CheckContext.Limit);
        await context.Broker.RunCtlAsync("start_app").WaitAsync(CheckContext.Limit);
        await MarkerMessage.WaitAsync(context, MarkerLimit);
    }
}
