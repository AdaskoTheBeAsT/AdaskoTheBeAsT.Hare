using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using Xunit;

[assembly: AssemblyFixture(typeof(AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest.BrokerFixture))]

namespace AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest;

/// <summary>One broker for all tests of this assembly. Tests use their own queue and stream names.</summary>
public sealed class BrokerFixture : IAsyncLifetime
{
    public BrokerContainer Broker { get; } = new();

    public async ValueTask InitializeAsync() => await Broker.StartAsync(CancellationToken.None);

    public ValueTask DisposeAsync() => Broker.DisposeAsync();
}
