using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

public sealed class TopologyTest : IAsyncDisposable
{
    private readonly StreamClient _client;

    public TopologyTest(BrokerFixture fixture)
    {
        _client = TestClients.Create(fixture.Broker.StreamEndpoint);
    }

    public ValueTask DisposeAsync() => _client.DisposeAsync();

    [Fact(Timeout = 60_000)]
    public async Task CreatesAndDeletesAStreamAsync()
    {
        var name = TestClients.NewName();
        var definition = new StreamDefinition(name)
        {
            MaxAge = TimeSpan.FromHours(1),
            MaxLengthBytes = 100_000_000,
            MaxSegmentSizeBytes = 10_000_000,
            LeaderLocator = StreamLeaderLocator.Balanced,
        };

        (await _client.Topology.StreamExistsAsync(name, TestContext.Current.CancellationToken)).Should().BeFalse();
        await _client.Topology.CreateStreamAsync(definition);
        await _client.Topology.CreateStreamAsync(definition);
        (await _client.Topology.StreamExistsAsync(name)).Should().BeTrue();

        await _client.Topology.DeleteStreamAsync(name);
        (await _client.Topology.StreamExistsAsync(name)).Should().BeFalse();
    }

    [Fact(Timeout = 60_000)]
    public async Task RefusesAnotherDefinitionForAnExistingStreamAsync()
    {
        var name = TestClients.NewName();
        await _client.Topology.CreateStreamAsync(new StreamDefinition(name), TestContext.Current.CancellationToken);

        var create = () => _client.Topology.CreateStreamAsync(
            new StreamDefinition(name)
            {
                MaxAge = TimeSpan.FromHours(1),
            });

        (await create.Should().ThrowAsync<BrokerException>())
            .Which.Code.Should()
            .Be((int)StreamResponseCode.PreconditionFailed);
    }

    [Fact(Timeout = 60_000)]
    public async Task DeletingAnUnknownStreamFailsAsync()
    {
        var delete = () =>
            _client.Topology.DeleteStreamAsync(TestClients.NewName(), TestContext.Current.CancellationToken);

        (await delete.Should().ThrowAsync<BrokerException>())
            .Which.Code.Should()
            .Be((int)StreamResponseCode.StreamDoesNotExist);
    }

    [Fact(Timeout = 60_000)]
    public async Task DescribesASuperStreamAsync()
    {
        var name = TestClients.NewName();
        var definition = SuperStreamDefinition.WithBindingKeys(name, ["eu", "us", "asia"]);

        await _client.Topology.CreateSuperStreamAsync(definition, TestContext.Current.CancellationToken);
        await _client.Topology.CreateSuperStreamAsync(definition);

        (await _client.Topology.GetPartitionsAsync(name)).Should().Equal($"{name}-eu", $"{name}-us", $"{name}-asia");
        (await _client.Topology.GetRouteAsync(name, "us")).Should().Equal($"{name}-us");
        (await _client.Topology.GetRouteAsync(name, "mars")).Should().BeEmpty();
        await _client.Topology.DeleteSuperStreamAsync(name);
        (await _client.Topology.StreamExistsAsync($"{name}-us")).Should().BeFalse();
    }

    [Fact(Timeout = 60_000)]
    public async Task RefusesOtherPartitionsForAnExistingSuperStreamAsync()
    {
        var name = TestClients.NewName();
        await _client.Topology.CreateSuperStreamAsync(
            SuperStreamDefinition.WithPartitions(name, 2),
            TestContext.Current.CancellationToken);

        var create = () => _client.Topology.CreateSuperStreamAsync(SuperStreamDefinition.WithPartitions(name, 3));

        (await create.Should().ThrowAsync<BrokerException>())
            .Which.Code.Should()
            .Be((int)StreamResponseCode.StreamAlreadyExists);
    }

    [Fact(Timeout = 60_000)]
    public async Task StoresOffsetsAsync()
    {
        var name = TestClients.NewName();
        await _client.Topology.CreateStreamAsync(new StreamDefinition(name), TestContext.Current.CancellationToken);

        (await _client.Offsets.QueryOffsetAsync("reader", name)).Should().BeNull();
        await _client.Offsets.StoreOffsetAsync("reader", name, 0);
        (await _client.Offsets.QueryOffsetAsync("reader", name)).Should().Be(0);
        await _client.Offsets.StoreOffsetAsync("reader", name, 41);
        (await _client.Offsets.QueryOffsetAsync("reader", name)).Should().Be(41);
    }

    [Fact(Timeout = 60_000)]
    public async Task ReadsStatisticsAsync()
    {
        var name = TestClients.NewName();
        await _client.Topology.CreateStreamAsync(new StreamDefinition(name), TestContext.Current.CancellationToken);
        await using var producer = await _client.CreateProducerAsync(new StreamProducerOptions(name));
        await producer.PublishBatchAsync(TestMessages.Bodies(10));

        var statistics = await _client.Topology.GetStatisticsAsync(name);

        statistics.FirstOffset.Should().Be(0);
        statistics.Values.Should().NotBeEmpty();
    }
}
