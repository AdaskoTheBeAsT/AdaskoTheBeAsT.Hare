using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>Resets all connections of an idle consumer.</summary>
internal sealed class RecoveryCheck : IStabilityCheck
{
    public string Name => "Recovery";

    public int MessageCount => 1;

    public bool AllowsDuplicates => false;

    public Task RunAsync(CheckContext context)
    {
        context.Phase = "reset";
        return context.Proxy.KillConnections() == 0
            ? throw new InvalidOperationException("No connection to reset.")
            : MarkerMessage.WaitAsync(context, CheckContext.Limit);
    }
}
