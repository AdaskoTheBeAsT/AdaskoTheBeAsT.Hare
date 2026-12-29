using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

public sealed class SuperStreamTest : IAsyncDisposable
{
    private const int PartitionCount = 3;

    private readonly BrokerFixture _fixture;
    private readonly StreamClient _client;
    private readonly string _superStream = TestClients.NewName("super");
    private readonly MessageCollector _collector = new();

    public SuperStreamTest(BrokerFixture fixture)
    {
        _fixture = fixture;
        _client = TestClients.Create(fixture.Broker.StreamEndpoint);
    }

    private StreamConsumerOptions FromTheStart =>
        new(_superStream)
        {
            Offset = StreamOffset.First,
        };

    public ValueTask DisposeAsync() => _client.DisposeAsync();

    [Fact(Timeout = 60_000)]
    public async Task MessagesOfOneKeyStayInOrderInOnePartitionAsync()
    {
        await using var producer = await CreateAsync(
            SuperStreamDefinition.WithPartitions(_superStream, PartitionCount),
            cancellationToken: TestContext.Current.CancellationToken);
        await using var consumer = await _client.ConsumeSuperStreamAsync(FromTheStart, _collector.HandleAsync);

        for (var i = 0; i < 300; i++)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"key{i % 10}");
            await producer.PublishAsync(
                key,
                TestMessages.Body(string.Create(CultureInfo.InvariantCulture, $"{key}:{i:d3}")));
        }

        await _collector.WaitForAsync(300);
        consumer.Partitions.Should().Equal(producer.Partitions);
        foreach (var group in _collector.Messages.GroupBy(
                     message => message.Text.Split(':')[0],
                     StringComparer.Ordinal))
        {
            group.Select(message => message.Stream).Distinct(StringComparer.Ordinal).Should().ContainSingle();
            group.Select(message => message.Text).Should().BeInAscendingOrder(StringComparer.Ordinal);
        }
    }

    [Fact(Timeout = 60_000)]
    public async Task RoutesByBindingKeyAsync()
    {
        await using var producer = await CreateAsync(
            SuperStreamDefinition.WithBindingKeys(_superStream, ["eu", "us"]),
            new BindingKeyPartitionRouter(),
            TestContext.Current.CancellationToken);
        await using var consumer = await _client.ConsumeSuperStreamAsync(FromTheStart, _collector.HandleAsync);

        await producer.PublishAsync("us", TestMessages.Body("one"));
        await producer.PublishAsync("us", TestMessages.Body("two"));
        var publish = async () => await producer.PublishAsync("mars", TestMessages.Body("three"));

        await publish.Should().ThrowAsync<PublishRejectedException>();
        await _collector.WaitForAsync(2);
        _collector.Messages.Should().OnlyContain(message => message.Stream == $"{_superStream}-us");
    }

    [Fact(Timeout = 60_000)]
    public async Task ADeletedPartitionFailsOnlyItsOwnMessagesAsync()
    {
        await using var producer = await CreateAsync(
            SuperStreamDefinition.WithBindingKeys(_superStream, ["eu", "us"]),
            new BindingKeyPartitionRouter(),
            TestContext.Current.CancellationToken);
        await producer.PublishAsync("eu", TestMessages.Body("one"));
        await producer.PublishAsync("us", TestMessages.Body("two"));

        await _client.Topology.DeleteStreamAsync($"{_superStream}-eu");

        var publish = async () =>
        {
            while (true)
            {
                await producer.PublishAsync("eu", TestMessages.Body("lost"));
            }
        };
        await publish.Should().ThrowAsync<HareException>();
        await producer.PublishAsync("us", TestMessages.Body("three"));
    }

    [Fact(Timeout = 60_000)]
    public async Task ADeletedPartitionEndsTheConsumerAsync()
    {
        await using var producer = await CreateAsync(
            SuperStreamDefinition.WithPartitions(_superStream, 2),
            cancellationToken: TestContext.Current.CancellationToken);
        var consumer = await _client.ConsumeSuperStreamAsync(FromTheStart, _collector.HandleAsync);

        await _client.Topology.DeleteStreamAsync($"{_superStream}-1");

        await consumer.Completion.WaitAsync(TimeSpan.FromSeconds(30));
        consumer.CloseReason.Should().BeOfType<BrokerException>();
    }

    [Fact(Timeout = 90_000)]
    public async Task ActiveConsumersAreBalancedWithoutLosingOrRepeatingMessagesAsync()
    {
        await using var producer = await CreateAsync(
            SuperStreamDefinition.WithPartitions(_superStream, PartitionCount),
            cancellationToken: TestContext.Current.CancellationToken);
        var options = FromTheStart with
        {
            Name = "group",
            Tracking = StreamOffsetTracking.Automatic,
            SingleActiveConsumer = true,
            InitialCredit = 2,
        };
        var second = new MessageCollector();
        await using var otherClient = TestClients.Create(_fixture.Broker.StreamEndpoint);
        await using var first = await _client.ConsumeSuperStreamAsync(options, _collector.HandleAsync);
        var expected = 0;
        for (var round = 0; round < 3; round++)
        {
            await PublishRoundAsync();
            await Eventually.TrueAsync(() => _collector.Count + second.Count >= expected, "all messages arrived");
            var before = second.Count;
            await using (var temporary = await otherClient.ConsumeSuperStreamAsync(options, second.HandleAsync))
            {
                while (second.Count == before)
                {
                    await PublishRoundAsync();
                    await Task.Delay(20, TestContext.Current.CancellationToken);
                }
            }
        }

        await PublishRoundAsync();
        await Eventually.TrueAsync(() => _collector.Count + second.Count >= expected, "all messages arrived");
        _collector.Texts.Concat(second.Texts)
            .Order(StringComparer.Ordinal)
            .Should()
            .Equal(TestMessages.Texts(expected).Order(StringComparer.Ordinal));

        async Task PublishRoundAsync()
        {
            for (var i = 0; i < 20; i++)
            {
                var text = string.Create(CultureInfo.InvariantCulture, $"m{expected}");
                await producer.PublishAsync(text, TestMessages.Body(text));
                expected++;
            }
        }
    }

    [Theory(Timeout = 90_000)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(4)]
    [InlineData(1 + (2 * PartitionCount))]
    public async Task ClosingLeavesNoConnectionWhileTheBrokerRepliesLateAsync(int connectionsBeforeTheClose)
    {
        await _client.Topology.CreateSuperStreamAsync(
            SuperStreamDefinition.WithPartitions(_superStream, PartitionCount),
            TestContext.Current.CancellationToken);
        await using var proxy = FaultProxy.Start(_fixture.Broker.StreamEndpoint);
        proxy.ReplyDelay = connection => connection == 1 ? TimeSpan.Zero : TimeSpan.FromMilliseconds(200);
        var client = new StreamClient(
            TestClients.CreateOptions(proxy.Endpoint) with
            {
                MaxConsumersPerConnection = 1,
                MaxProducersPerConnection = 1,
            });
        var producer = await client.CreateSuperStreamProducerAsync(new SuperStreamProducerOptions(_superStream));
        using var stop = new CancellationTokenSource();
        var consuming = client.ConsumeSuperStreamAsync(FromTheStart, _collector.HandleAsync, stop.Token);
        await Eventually.TrueAsync(
            () => proxy.AcceptedConnections >= connectionsBeforeTheClose,
            "the connections are being opened");

        await producer.DisposeAsync();
        await client.DisposeAsync();

        await Eventually.TrueAsync(
            () => proxy.OpenConnections == 0,
            "the proxy saw every socket close",
            TimeSpan.FromMilliseconds(500));
        var consume = async () => await consuming;
        if (!consuming.IsCompletedSuccessfully)
        {
            await consume.Should().ThrowAsync<Exception>();
        }
    }

    [Fact(Timeout = 60_000)]
    public async Task ClosingAConsumerThatIsReadyLeavesOnlyTheLocatorConnectionAsync()
    {
        await _client.Topology.CreateSuperStreamAsync(
            SuperStreamDefinition.WithPartitions(_superStream, PartitionCount),
            TestContext.Current.CancellationToken);
        await using var proxy = FaultProxy.Start(_fixture.Broker.StreamEndpoint);
        proxy.ReplyDelay = connection => connection == 1 ? TimeSpan.Zero : TimeSpan.FromMilliseconds(100);
        await using var client = new StreamClient(
            TestClients.CreateOptions(proxy.Endpoint) with
            {
                MaxConsumersPerConnection = 1,
            });
        var consumer = await client.ConsumeSuperStreamAsync(FromTheStart, _collector.HandleAsync);
        proxy.OpenConnections.Should().Be(1 + PartitionCount);

        await consumer.DisposeAsync();

        await Eventually.TrueAsync(
            () => proxy.OpenConnections == 1,
            "the proxy saw every socket close",
            TimeSpan.FromMilliseconds(500));
        await client.DisposeAsync();
        await Eventually.TrueAsync(
            () => proxy.OpenConnections == 0,
            "the proxy saw every socket close",
            TimeSpan.FromMilliseconds(500));
    }

    private async Task<SuperStreamProducer> CreateAsync(
        SuperStreamDefinition definition,
        IPartitionRouter? router = null,
        CancellationToken cancellationToken = default)
    {
        await _client.Topology.CreateSuperStreamAsync(definition, cancellationToken);
        return await _client.CreateSuperStreamProducerAsync(
            new SuperStreamProducerOptions(_superStream)
            {
                Router = router ?? new HashPartitionRouter(),
            },
            cancellationToken);
    }
}
