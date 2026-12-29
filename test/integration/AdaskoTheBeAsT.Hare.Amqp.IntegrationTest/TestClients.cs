using System;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;

namespace AdaskoTheBeAsT.Hare.Amqp.IntegrationTest;

/// <summary>Creates clients and names for the tests.</summary>
internal static class TestClients
{
    public static AmqpClient Create(
        HareEndpoint endpoint,
        string password = BrokerContainer.Password,
        AmqpTopologyHandler? topology = null,
        TimeSpan? closeTimeout = null,
        int maxFrameSize = 128 * 1024) =>
        new(
            new AmqpClientOptions
            {
                Endpoints = [endpoint],
                Credentials = new StaticCredentialsProvider(BrokerContainer.UserName, password),
                ClientName = "hare-integration-test",
                ReconnectPolicy = new ExponentialBackoffReconnectPolicy(
                    TimeSpan.FromMilliseconds(50),
                    TimeSpan.FromMilliseconds(500),
                    maxAttempts: int.MaxValue),
                Topology = topology,
                CloseTimeout = closeTimeout ?? TimeSpan.FromSeconds(10),
                MaxFrameSize = maxFrameSize,
            });

    public static string CreateName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";
}
