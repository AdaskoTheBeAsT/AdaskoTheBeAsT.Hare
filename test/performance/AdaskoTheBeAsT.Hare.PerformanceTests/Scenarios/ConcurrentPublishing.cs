using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

/// <summary>Publishes like a busy web application: many callers, and each of them waits for its own confirmation.</summary>
public static class ConcurrentPublishing
{
    public const int Callers = 256;

    public static Task RunAsync(
        int count,
        Func<ValueTask> publish)
    {
        ArgumentOutOfRangeException.ThrowIfNotEqual(count % Callers, 0);
        var callers = new Task[Callers];
        for (var i = 0; i < callers.Length; i++)
        {
            callers[i] = Task.Run(() => PublishAsync(count / Callers, publish));
        }

        return Task.WhenAll(callers);
    }

    public static async Task PublishAsync(
        int count,
        Func<ValueTask> publish)
    {
        ArgumentNullException.ThrowIfNull(publish);
        for (var i = 0; i < count; i++)
        {
            await publish();
        }
    }
}
