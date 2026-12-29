namespace AdaskoTheBeAsT.Hare.PerformanceTests;

/// <summary>What a run measures. Time and allocations are measured in different runs, so that neither affects the other.</summary>
public enum BenchmarkSuite
{
    Performance = 0,
    Allocations = 1,
}
