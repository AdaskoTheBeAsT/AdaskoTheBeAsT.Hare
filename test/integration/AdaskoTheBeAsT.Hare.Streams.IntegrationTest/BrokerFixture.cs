using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using Xunit;

[assembly: AssemblyFixture(typeof(AdaskoTheBeAsT.Hare.Streams.IntegrationTest.BrokerFixture))]

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

/// <summary>One broker for all tests of this assembly. Tests use their own queue and stream names.</summary>
public sealed class BrokerFixture : IAsyncLifetime
{
    // On Windows a port that Docker publishes on all interfaces stops answering after connections were closed early.
    public BrokerContainer Broker { get; } = new(isLoopbackOnly: true);

    public async ValueTask InitializeAsync() => await Broker.StartAsync(CancellationToken.None);

    public ValueTask DisposeAsync() => Broker.DisposeAsync();
}
