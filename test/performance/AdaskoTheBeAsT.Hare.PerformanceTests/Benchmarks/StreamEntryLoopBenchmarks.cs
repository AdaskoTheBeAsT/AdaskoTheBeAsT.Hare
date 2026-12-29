using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;
using BenchmarkDotNet.Attributes;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

/// <summary>
/// The send loop of <see cref="StreamSendLoopBenchmarks"/> with 100 messages in every stream entry. One operation is one
/// published and confirmed message.
/// </summary>
public class StreamEntryLoopBenchmarks : ScenarioBenchmarks
{
    // Ten times as many as in the other benchmarks, because an iteration would otherwise take only milliseconds.
    private const int Messages = 256 * 4000;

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

    private Task PublishAsync() => ((IEntryLoopScenario)Scenario).PublishEntriesInOneLoopAsync(Messages, Body);
}
