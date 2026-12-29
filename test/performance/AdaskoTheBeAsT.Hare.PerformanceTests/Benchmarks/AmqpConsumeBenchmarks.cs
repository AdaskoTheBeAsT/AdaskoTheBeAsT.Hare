using AdaskoTheBeAsT.Hare.PerformanceTests.Filling;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

public class AmqpConsumeBenchmarks : ConsumeBenchmarks<OfficialAmqpScenario, HareAmqpScenario, AmqpQueueFiller>;
