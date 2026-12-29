using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>Publishes and receives without any fault. The close that follows is the interesting part.</summary>
internal sealed class LifecycleCheck : IStabilityCheck
{
    public string Name => "Lifecycle";

    public int MessageCount => 4096;

    public bool AllowsDuplicates => false;

    public async Task RunAsync(CheckContext context)
    {
        context.Phase = "publish and receive";
        context.AllConfirmed = false;
        await PublishAsync(context).WaitAsync(CheckContext.Limit);
        context.AllConfirmed = true;
        await context.Deliveries.AllReceived.WaitAsync(CheckContext.Limit);
    }

    private static async Task PublishAsync(CheckContext context)
    {
        var pending = new Task[ConcurrentPublishing.Callers];
        for (var offset = 0; offset < context.Deliveries.Expected; offset += pending.Length)
        {
            for (var i = 0; i < pending.Length; i++)
            {
                pending[i] = context.Scenario.PublishOneByOneAsync(1, context.Deliveries[offset + i]);
            }

            await Task.WhenAll(pending);
        }
    }
}
