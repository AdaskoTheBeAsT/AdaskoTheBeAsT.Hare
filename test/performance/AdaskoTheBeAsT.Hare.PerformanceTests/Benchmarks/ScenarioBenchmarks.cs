using System;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;
using BenchmarkDotNet.Attributes;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

/// <summary>
/// The life of a scenario. BenchmarkDotNet runs every case in its own process, and every process starts its own broker, so
/// no case leaves anything behind for the next one. All iterations of a case start from the same state.
/// </summary>
[SuppressMessage(
    "Design",
    "CA1001:Types that own disposable fields should be disposable",
    Justification = "CloseAsync disposes it.")]
public abstract class ScenarioBenchmarks
{
    /// <summary>A case that takes longer is stuck. Without a limit it would stop the whole run.</summary>
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(2);

    /// <summary>A new broker still works in the background for a moment.</summary>
    private static readonly TimeSpan SettlingTime = TimeSpan.FromSeconds(5);

    private readonly CpuMeter _cpu = new();
    private BrokerContainer? _broker;
    private IMessagingScenario? _scenario;

    [Params(100, 1024)]
    public int BodySize { get; set; }

    protected byte[] Body { get; private set; } = [];

    protected BrokerContainer Broker => _broker ?? throw NotOpen();

    protected IMessagingScenario Scenario => _scenario ?? throw NotOpen();

    protected abstract int MessageCount { get; }

    [IterationSetup]
    public async Task PrepareIterationAsync()
    {
        await PrepareAsync(Scenario).WaitAsync(Limit);
        _cpu.Start();
    }

    [IterationCleanup]
    public Task CleanUpIterationAsync()
    {
        _cpu.Stop(MessageCount);
        return CleanUpAsync(Scenario).WaitAsync(Limit);
    }

    [GlobalCleanup]
    public async Task CloseAsync()
    {
        _cpu.Report(
            string.Create(
                CultureInfo.InvariantCulture,
                $"{GetType().BaseType?.Name} {Scenario.GetType().Name} {BodySize}"));
        await Scenario.DisposeAsync().AsTask().WaitAsync(Limit);
        await Broker.DisposeAsync();
    }

    protected static Task RunAsync(Task work)
    {
        ArgumentNullException.ThrowIfNull(work);
        return work.WaitAsync(Limit);
    }

    protected async Task OpenAsync(IMessagingScenario scenario)
    {
        ArgumentNullException.ThrowIfNull(scenario);
        Body = new byte[BodySize];
        _broker = new BrokerContainer(isLoopbackOnly: true);
        await _broker.StartAsync(CancellationToken.None);
        await Task.Delay(SettlingTime);
        _scenario = scenario;
        await scenario.OpenAsync(_broker);
    }

    protected abstract Task PrepareAsync(IMessagingScenario scenario);

    protected virtual Task CleanUpAsync(IMessagingScenario scenario) => Task.CompletedTask;

    private static InvalidOperationException NotOpen() => new("The scenario is not open.");
}
