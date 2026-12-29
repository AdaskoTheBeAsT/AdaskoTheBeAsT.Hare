using System.Collections.Generic;
using AdaskoTheBeAsT.Hare.PerformanceTests.Filling;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

internal static class StabilityClients
{
    public static IReadOnlyList<StabilityClient> All { get; } =
    [
        CreateAmqp<OfficialAmqp091Scenario, Amqp091QueueFiller>(),
        CreateAmqp<HareAmqp091Scenario, Amqp091QueueFiller>(),
        CreateAmqp<OfficialAmqpScenario, AmqpQueueFiller>(),
        CreateAmqp<HareAmqpScenario, AmqpQueueFiller>(),
        CreateStream<OfficialStreamScenario>(),
        CreateStream<HareStreamScenario>(),
    ];

    private static StabilityClient CreateAmqp<TScenario, TFiller>()
        where TScenario : IMessagingScenario, new()
        where TFiller : IDestinationFiller, new() =>
        new(typeof(TScenario).Name, () => new TScenario(), () => new TFiller(), static broker => broker.AmqpEndpoint);

    private static StabilityClient CreateStream<TScenario>()
        where TScenario : IMessagingScenario, new() =>
        new(
            typeof(TScenario).Name,
            () => new TScenario(),
            () => new StreamFiller(),
            static broker => broker.StreamEndpoint);
}
