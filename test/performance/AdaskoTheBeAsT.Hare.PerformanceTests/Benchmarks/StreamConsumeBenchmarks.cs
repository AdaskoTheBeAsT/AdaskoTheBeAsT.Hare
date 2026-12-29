using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.PerformanceTests.Filling;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

public class StreamConsumeBenchmarks : ConsumeBenchmarks<OfficialStreamScenario, HareStreamScenario, StreamFiller>
{
    protected override async Task CleanUpAsync(IMessagingScenario scenario)
    {
        // Let the reader finish before closing between timed samples. The stability run closes immediately.
        await Task.Delay(TimeSpan.FromMilliseconds(200));
        await base.CleanUpAsync(scenario);
    }
}
