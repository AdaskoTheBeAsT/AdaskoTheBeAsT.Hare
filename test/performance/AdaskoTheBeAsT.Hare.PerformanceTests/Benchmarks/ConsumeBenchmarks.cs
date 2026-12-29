using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.PerformanceTests.Filling;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;
using BenchmarkDotNet.Attributes;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

/// <summary>One operation is one received and acknowledged message.</summary>
#pragma warning disable S2436 // Benchmark base class parameterizes official client, Hare client, and filler.
public abstract class ConsumeBenchmarks<TOfficial, THare, TFiller> : ScenarioBenchmarks
#pragma warning restore S2436
    where TOfficial : IMessagingScenario, new()
    where THare : IMessagingScenario, new()
    where TFiller : IDestinationFiller, new()
{
    private const int Messages = 256 * 400;

    private readonly TFiller _filler = new();

    protected override int MessageCount => Messages;

    [GlobalSetup(Target = nameof(OfficialAsync))]
    public Task OpenOfficialAsync() => OpenAsync(new TOfficial());

    [GlobalSetup(Target = nameof(HareAsync))]
    public Task OpenHareAsync() => OpenAsync(new THare());

    [Benchmark(Baseline = true, OperationsPerInvoke = Messages)]
    public Task OfficialAsync() => RunAsync(Scenario.ConsumeAsync(Messages));

    [Benchmark(OperationsPerInvoke = Messages)]
    public Task HareAsync() => RunAsync(Scenario.ConsumeAsync(Messages));

    protected override Task PrepareAsync(IMessagingScenario scenario)
    {
        ArgumentNullException.ThrowIfNull(scenario);
        return _filler.FillAsync(Broker, scenario.Destination, Messages, Body);
    }

    protected override Task CleanUpAsync(IMessagingScenario scenario)
    {
        ArgumentNullException.ThrowIfNull(scenario);
        return scenario.StopConsumingAsync();
    }
}
