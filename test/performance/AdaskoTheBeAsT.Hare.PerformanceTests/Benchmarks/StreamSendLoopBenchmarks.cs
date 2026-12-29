using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;
using BenchmarkDotNet.Attributes;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

/// <summary>
/// The same send loop and the same limit of unconfirmed messages for both stream clients, which build the batches by
/// themselves. One operation is one published and confirmed message.
/// </summary>
public class StreamSendLoopBenchmarks : ScenarioBenchmarks
{
    private const int Messages = 256 * 400;

    protected override int MessageCount => Messages;

    [GlobalSetup(Target = nameof(OfficialAsync))]
    public Task OpenOfficialAsync() => OpenAsync(new OfficialStreamScenario());

    [GlobalSetup(Target = nameof(HareAsync))]
    public Task OpenHareAsync() => OpenAsync(new HareStreamScenario());

    [Benchmark(Baseline = true, OperationsPerInvoke = Messages)]
    public Task OfficialAsync() => RunAsync(PublishAsync());

    [Benchmark(OperationsPerInvoke = Messages)]
    public Task HareAsync() => RunAsync(PublishAsync());

    protected override Task PrepareAsync(IMessagingScenario scenario)
    {
        ArgumentNullException.ThrowIfNull(scenario);
        return scenario.ClearAsync();
    }

    private Task PublishAsync() => ((ISendLoopScenario)Scenario).PublishInOneLoopAsync(Messages, Body);
}
