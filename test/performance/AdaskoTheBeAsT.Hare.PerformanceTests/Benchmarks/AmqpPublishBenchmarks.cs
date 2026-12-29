using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Benchmarks;

public class AmqpPublishBenchmarks : PublishBenchmarks<OfficialAmqpScenario, HareAmqpScenario>;
