using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;
using BenchmarkDotNet.Attributes;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

/// <summary>The time between publishing a message and its confirmation, without any other traffic.</summary>
public abstract class PublishOneByOneBenchmarks<TOfficial, THare> : ScenarioBenchmarks
    where TOfficial : IMessagingScenario, new()
    where THare : IMessagingScenario, new()
{
    private const int Messages = 2000;

    protected override int MessageCount => Messages;

    [GlobalSetup(Target = nameof(OfficialAsync))]
    public Task OpenOfficialAsync() => OpenAsync(new TOfficial());

    [GlobalSetup(Target = nameof(HareAsync))]
    public Task OpenHareAsync() => OpenAsync(new THare());

    [Benchmark(Baseline = true, OperationsPerInvoke = Messages)]
    public Task OfficialAsync() => RunAsync(Scenario.PublishOneByOneAsync(Messages, Body));

    [Benchmark(OperationsPerInvoke = Messages)]
    public Task HareAsync() => RunAsync(Scenario.PublishOneByOneAsync(Messages, Body));

    protected override Task PrepareAsync(IMessagingScenario scenario)
    {
        ArgumentNullException.ThrowIfNull(scenario);
        return scenario.ClearAsync();
    }
}
