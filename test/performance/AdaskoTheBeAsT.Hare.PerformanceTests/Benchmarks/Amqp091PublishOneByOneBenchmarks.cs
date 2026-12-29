using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

public class Amqp091PublishOneByOneBenchmarks : PublishOneByOneBenchmarks<OfficialAmqp091Scenario, HareAmqp091Scenario>;
