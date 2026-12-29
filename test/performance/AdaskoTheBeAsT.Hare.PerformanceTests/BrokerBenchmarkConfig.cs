using BenchmarkDotNet.Columns;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Engines;
using BenchmarkDotNet.Exporters;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Loggers;

namespace AdaskoTheBeAsT.Hare.PerformanceTests;

/// <summary>Every iteration is one long run against a real broker, so a few iterations are enough.</summary>
public sealed class BrokerBenchmarkConfig : ManualConfig
{
    private const int FewIterations = 3;

    public BrokerBenchmarkConfig(
        BenchmarkSuite suite,
        bool isQuick)
    {
        var isShort = isQuick || suite == BenchmarkSuite.Allocations;
        AddJob(
            Job.Default
                .WithStrategy(RunStrategy.Monitoring)
                .WithLaunchCount(1)
                .WithWarmupCount(isShort ? FewIterations : 5)
                .WithIterationCount(isShort ? FewIterations : 15)
                .WithInvocationCount(1)
                .WithUnrollFactor(1)
                .WithId(isQuick ? "Quick" : suite.ToString()));
        if (suite == BenchmarkSuite.Allocations)
        {
            AddDiagnoser(MemoryDiagnoser.Default);
        }

        AddColumnProvider(DefaultColumnProviders.Instance);
        AddLogger(ConsoleLogger.Default);
        AddExporter(MarkdownExporter.GitHub);
    }
}
