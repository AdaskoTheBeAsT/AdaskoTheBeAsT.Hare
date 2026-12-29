using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

public class AmqpPublishOneByOneBenchmarks : PublishOneByOneBenchmarks<OfficialAmqpScenario, HareAmqpScenario>;
