using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;

namespace AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest;

/// <summary>Creates clients, names and bodies for the tests.</summary>
internal static class TestClients
{
    public static Amqp091Client Create(
        HareEndpoint endpoint,
        string password = BrokerContainer.Password,
        Func<IAmqp091Topology, CancellationToken, ValueTask>? topology = null) =>
        new(CreateOptions(endpoint, password, topology));

    public static Amqp091ClientOptions CreateOptions(
        HareEndpoint endpoint,
        string password = BrokerContainer.Password,
        Func<IAmqp091Topology, CancellationToken, ValueTask>? topology = null) =>
        new()
        {
            Endpoints = [endpoint],
            Credentials = new StaticCredentialsProvider(BrokerContainer.UserName, password),
            ClientName = "hare-integration-test",
            ReconnectPolicy = new ExponentialBackoffReconnectPolicy(
                TimeSpan.FromMilliseconds(50),
                TimeSpan.FromMilliseconds(500),
                maxAttempts: int.MaxValue),
            Topology = topology,
        };

    public static string CreateName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    public static ReadOnlyMemory<byte> Encode(string text) => Encoding.UTF8.GetBytes(text);

    public static string Decode(ReadOnlyMemory<byte> body) => Encoding.UTF8.GetString(body.Span);
}
