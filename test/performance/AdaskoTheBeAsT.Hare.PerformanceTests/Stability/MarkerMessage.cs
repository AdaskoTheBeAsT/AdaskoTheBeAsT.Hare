using System;
using System.Diagnostics;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>Proves that an idle consumer works again after a fault.</summary>
internal static class MarkerMessage
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Sends one message through a separate connection, because the client under test may not be able to publish yet.
    /// Measures the time until the consumer gets it.
    /// </summary>
    /// <param name="context">The running check.</param>
    /// <param name="attemptLimit">When to send the message again.</param>
    public static async Task WaitAsync(
        CheckContext context,
        TimeSpan attemptLimit)
    {
        context.Phase = "recover";
        var start = Stopwatch.GetTimestamp();
        var received = context.Deliveries.AllReceived.WaitAsync(CheckContext.Limit);
        var marker = SendAsync(context, attemptLimit);
        if (await Task.WhenAny(marker, received) == marker)
        {
            await marker;
        }

        await received;
        context.Recovery = Stopwatch.GetElapsedTime(start);
        await marker.WaitAsync(CheckContext.Limit);
    }

    /// <summary>A broker that just started may refuse the first connections.</summary>
    private static async Task SendAsync(
        CheckContext context,
        TimeSpan attemptLimit)
    {
        var start = Stopwatch.GetTimestamp();
        while (true)
        {
            try
            {
                await context.Client.CreateFiller()
                    .FillAsync(context.Broker, context.Scenario.Destination, 1, context.Deliveries[0])
                    .WaitAsync(attemptLimit);
                return;
            }
            catch (Exception) when (Stopwatch.GetElapsedTime(start) < CheckContext.Limit)
            {
                await Task.Delay(RetryDelay);
            }
        }
    }
}
