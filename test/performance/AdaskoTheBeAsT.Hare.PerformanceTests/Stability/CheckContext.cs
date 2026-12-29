using System;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>What a check works with, and what it reports.</summary>
internal sealed class CheckContext(
    StabilityClient client,
    IMessagingScenario scenario,
    BrokerContainer broker,
    FaultProxy proxy,
    DeliveryCheck deliveries)
{
    /// <summary>The time limit of every step.</summary>
    public static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    public StabilityClient Client { get; } = client;

    public IMessagingScenario Scenario { get; } = scenario;

    public BrokerContainer Broker { get; } = broker;

    /// <summary>Gets the proxy between the client and the broker.</summary>
    public FaultProxy Proxy { get; } = proxy;

    public DeliveryCheck Deliveries { get; } = deliveries;

    /// <summary>Gets or sets what the check is doing. It becomes a part of the error message.</summary>
    public string Phase { get; set; } = "open";

    public bool? AllConfirmed { get; set; }

    public int? FailedPublishes { get; set; }

    public TimeSpan? Recovery { get; set; }
}
