using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

public class Amqp091PublishBenchmarks : PublishBenchmarks<OfficialAmqp091Scenario, HareAmqp091Scenario>;
