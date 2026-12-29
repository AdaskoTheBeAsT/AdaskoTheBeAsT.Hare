using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>
/// Resets all connections again and again while messages are published and received. The application repeats every
/// publish that fails, so no message may get lost, but some arrive twice.
/// </summary>
internal sealed class KillsUnderLoadCheck : IStabilityCheck
{
    /// <summary>Some clients need five seconds or more for every reconnect.</summary>
    private static readonly TimeSpan PublishLimit = TimeSpan.FromMinutes(3);

    public string Name => "KillsUnderLoad";

    public int MessageCount => 9600;

    public bool AllowsDuplicates => true;

    public async Task RunAsync(CheckContext context)
    {
        context.Phase = "publish while connections are reset";
        context.AllConfirmed = false;
        var load = new InterruptedLoad(context.Scenario, context.Proxy, context.Deliveries);
        try
        {
            await load.RunAsync().WaitAsync(PublishLimit);
        }
        finally
        {
            context.FailedPublishes = load.FailedPublishes;
        }

        context.AllConfirmed = true;
        context.Phase = "receive after the last reset";
        await context.Deliveries.AllReceived.WaitAsync(CheckContext.Limit);
    }
}
