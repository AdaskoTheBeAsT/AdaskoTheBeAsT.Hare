using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

/// <summary>Publishes batches from a few callers, so that the next batch is on its way before the last one is confirmed.</summary>
public static class BatchPublishing
{
    public const int BatchSize = 256;
    private const int Callers = 8;

    public static Task RunAsync(
        int count,
        Func<ValueTask> publishBatch)
    {
        ArgumentOutOfRangeException.ThrowIfNotEqual(count % (BatchSize * Callers), 0);
        var callers = new Task[Callers];
        for (var i = 0; i < callers.Length; i++)
        {
            callers[i] = Task.Run(() => ConcurrentPublishing.PublishAsync(count / (BatchSize * Callers), publishBatch));
        }

        return Task.WhenAll(callers);
    }

    /// <summary>Publishes one batch with a client that has no call for it.</summary>
    public static async ValueTask PublishTogetherAsync(Func<ValueTask> publish)
    {
        ArgumentNullException.ThrowIfNull(publish);
        var confirmations = new ValueTask[BatchSize];
        for (var i = 0; i < confirmations.Length; i++)
        {
            confirmations[i] = publish();
        }

        foreach (var confirmation in confirmations)
        {
            await confirmation;
        }
    }
}
