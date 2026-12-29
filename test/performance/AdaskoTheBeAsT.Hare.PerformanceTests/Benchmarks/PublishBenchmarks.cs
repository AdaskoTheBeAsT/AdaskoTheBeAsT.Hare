using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

/// <summary>Many messages at the same time. One operation is one published and confirmed message.</summary>
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory, BenchmarkLogicalGroupRule.ByParams)]
public abstract class PublishBenchmarks<TOfficial, THare> : ScenarioBenchmarks
    where TOfficial : IBatchPublishingScenario, new()
    where THare : IBatchPublishingScenario, new()
{
    private const int Messages = 256 * 400;

    protected override int MessageCount => Messages;

    [GlobalSetup(Targets = [nameof(OfficialAsync), nameof(OfficialBatchesAsync)])]
    public Task OpenOfficialAsync() => OpenAsync(new TOfficial());

    [GlobalSetup(Targets = [nameof(HareAsync), nameof(HareBatchesAsync)])]
    public Task OpenHareAsync() => OpenAsync(new THare());

    /// <summary>256 callers, and each of them waits for the confirmation of its own message.</summary>
    [BenchmarkCategory("Concurrent")]
    [Benchmark(Baseline = true, OperationsPerInvoke = Messages)]
    public Task OfficialAsync() => RunAsync(Scenario.PublishAsync(Messages, Body));

    [BenchmarkCategory("Concurrent")]
    [Benchmark(OperationsPerInvoke = Messages)]
    public Task HareAsync() => RunAsync(Scenario.PublishAsync(Messages, Body));

    /// <summary>Each client's batch strategy waits for every confirmation before returning.</summary>
    [BenchmarkCategory("Batch")]
    [Benchmark(Baseline = true, OperationsPerInvoke = Messages)]
    public Task OfficialBatchesAsync() => RunAsync(PublishBatchesAsync());

    [BenchmarkCategory("Batch")]
    [Benchmark(OperationsPerInvoke = Messages)]
    public Task HareBatchesAsync() => RunAsync(PublishBatchesAsync());

    protected override Task PrepareAsync(IMessagingScenario scenario)
    {
        ArgumentNullException.ThrowIfNull(scenario);
        return scenario.ClearAsync();
    }

    private Task PublishBatchesAsync() => ((IBatchPublishingScenario)Scenario).PublishBatchesAsync(Messages, Body);
}
