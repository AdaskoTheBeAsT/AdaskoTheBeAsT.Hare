using AdaskoTheBeAsT.Hare.PerformanceTests.Filling;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

public class Amqp091ConsumeBenchmarks
    : ConsumeBenchmarks<OfficialAmqp091Scenario, HareAmqp091Scenario, Amqp091QueueFiller>;
