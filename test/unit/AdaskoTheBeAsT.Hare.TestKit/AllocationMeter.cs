using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.TestKit;

/// <summary>Measures managed allocations.</summary>
public static class AllocationMeter
{
    /// <summary>The skip reason for allocation tests.</summary>
    public const string SkipReason = "Debug builds allocate a class for every async state machine.";

    /// <summary>
    /// The pause before every round. The runtime waits 100 ms before it optimizes new code, and code that is not
    /// optimized yet allocates more.
    /// </summary>
    private const int TieringPauseInMilliseconds = 150;

    /// <summary>Gets a value indicating whether this is an optimized build, the only kind worth measuring.</summary>
    public static bool IsReleaseBuild
    {
        get
        {
#if DEBUG
            return false;
#else
            return true;
#endif
        }
    }

    /// <summary>
    /// Runs the action <paramref name="warmup"/> times, then measures the average number of bytes that all threads
    /// allocate per run. The lowest of several rounds counts, because timers and other tests allocate too.
    /// </summary>
    public static Task<double> MeasureAsync(
        Func<Task> action,
        int warmup,
        int runs,
        int rounds = 5) =>

        // On the thread pool, because every continuation that goes through the context of xUnit allocates.
        Task.Run(() => MeasureCoreAsync(action, warmup, runs, rounds));

    /// <summary>Measures the bytes that the calling thread allocates per run of a synchronous action.</summary>
    public static double Measure(
        Action action,
        int warmup,
        int runs)
    {
        for (var i = 0; i < warmup; i++)
        {
            action();
        }

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < runs; i++)
        {
            action();
        }

        return (GC.GetAllocatedBytesForCurrentThread() - before) / (double)runs;
    }

    private static async Task<double> MeasureCoreAsync(
        Func<Task> action,
        int warmup,
        int runs,
        int rounds)
    {
        for (var i = 0; i < warmup; i++)
        {
            await action();
        }

        var best = double.MaxValue;
        for (var round = 0; round < rounds; round++)
        {
            await Task.Delay(TieringPauseInMilliseconds);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            var before = GC.GetTotalAllocatedBytes(precise: true);
            for (var i = 0; i < runs; i++)
            {
                await action();
            }

            best = Math.Min(best, (GC.GetTotalAllocatedBytes(precise: true) - before) / (double)runs);
        }

        return best;
    }
}
