using System;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.PerformanceTests.Filling;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>A client under test.</summary>
/// <param name="Name">The scenario type, which also selects the client on the command line.</param>
/// <param name="CreateScenario">Creates the client with its application code.</param>
/// <param name="CreateFiller">Creates a sender that works without the client under test.</param>
/// <param name="GetEndpoint">Selects the port for the protocol.</param>
internal sealed record StabilityClient(
    string Name,
    Func<IMessagingScenario> CreateScenario,
    Func<IDestinationFiller> CreateFiller,
    Func<BrokerContainer, HareEndpoint> GetEndpoint);
