using System;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

internal static class TestClients
{
    public static StreamClientOptions CreateOptions(HareEndpoint endpoint) =>
        new()
        {
            Endpoints = [endpoint],
            AddressResolver = new FixedAddressResolver(endpoint),
            Credentials = new StaticCredentialsProvider(BrokerContainer.UserName, BrokerContainer.Password),
            ClientName = "hare-streams-test",
            ReconnectPolicy = new ExponentialBackoffReconnectPolicy(
                TimeSpan.FromMilliseconds(50),
                TimeSpan.FromMilliseconds(500),
                int.MaxValue),
        };

    public static StreamClient Create(HareEndpoint endpoint) => new(CreateOptions(endpoint));

    public static string NewName(string prefix = "hare") => $"{prefix}-{Guid.NewGuid():N}";
}
