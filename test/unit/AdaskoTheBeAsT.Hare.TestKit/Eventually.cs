using System;
using System.Diagnostics;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.TestKit;

/// <summary>Waits for a condition that another task makes true.</summary>
public static class Eventually
{
    public static async Task TrueAsync(
        Func<bool> condition,
        string description,
        TimeSpan? timeout = null)
    {
        var limit = timeout ?? TimeSpan.FromSeconds(10);
        var started = Stopwatch.GetTimestamp();
        while (!condition())
        {
            if (Stopwatch.GetElapsedTime(started) > limit)
            {
                throw new TimeoutException($"Timed out while waiting until {description}.");
            }

            await Task.Delay(5);
        }
    }
}
