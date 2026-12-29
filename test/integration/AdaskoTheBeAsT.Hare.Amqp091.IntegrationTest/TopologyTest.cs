using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest;

public sealed class TopologyTest
{
    private const int TestTimeout = 60_000;

    private readonly BrokerFixture _fixture;

    public TopologyTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ExchangesAndBindingsRouteMessagesAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var source = TestClients.CreateName("source");
        var target = TestClients.CreateName("target");
        var queue = TestClients.CreateName("topology");

        await channel.ExchangeDeclareAsync(source, Amqp091ExchangeType.Topic, cancellationToken: testToken);
        await channel.ExchangeDeclareAsync(
            target,
            Amqp091ExchangeType.Fanout,
            isInternal: true,
            cancellationToken: testToken);
        await channel.ExchangeDeclarePassiveAsync(source, testToken);
        await channel.ExchangeBindAsync(target, source, "orders.#", cancellationToken: testToken);
        var declared = await channel.QueueDeclareAsync(queue, cancellationToken: testToken);
        await channel.QueueBindAsync(queue, target, string.Empty, cancellationToken: testToken);
        await PublishAsync(channel, source, "orders.new.today", isRouted: true);
        await PublishAsync(channel, source, "invoices.new", isRouted: false);

        declared.Should().Be(new Amqp091QueueInfo(queue, 0, 0));
        (await channel.QueuePurgeAsync(queue, testToken)).Should().Be(1);
        await channel.QueueUnbindAsync(queue, target, string.Empty, cancellationToken: testToken);
        await PublishAsync(channel, source, "orders.new", isRouted: false);
        await channel.ExchangeUnbindAsync(target, source, "orders.#", cancellationToken: testToken);
        await channel.ExchangeDeleteAsync(source, ifUnused: true, testToken);
        await channel.ExchangeDeleteAsync(target, ifUnused: true, testToken);
        (await channel.QueueDeleteAsync(queue, ifUnused: true, ifEmpty: true, testToken)).Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task HeadersExchangeUsesTheArgumentsOfTheBindingAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var exchange = TestClients.CreateName("headers");
        await channel.ExchangeDeclareAsync(exchange, Amqp091ExchangeType.Headers, cancellationToken: testToken);
        var queue = (await channel.QueueDeclareAsync(string.Empty, exclusive: true, cancellationToken: testToken)).Name;
        await channel.QueueBindAsync(
            queue,
            exchange,
            string.Empty,
            new AmqpMap
            {
                ["x-match"] = "all",
                ["color"] = "red",
                ["size"] = 3,
            },
            testToken);

        var matching = new AmqpMap
        {
            ["color"] = "red",
            ["size"] = 3,
        };
        var other = new AmqpMap
        {
            ["color"] = "red",
            ["size"] = 4,
        };
        await PublishAsync(channel, exchange, string.Empty, isRouted: true, matching);
        await PublishAsync(channel, exchange, string.Empty, isRouted: false, other);

        queue.Should().StartWith("amq.gen-");
        await channel.ExchangeDeleteAsync(exchange, cancellationToken: testToken);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PassiveDeclareOfAMissingQueueClosesOnlyTheChannelAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        await using var other = await connection.OpenChannelAsync(cancellationToken: testToken);
        var missing = TestClients.CreateName("missing");

        var declare = () => channel.QueueDeclarePassiveAsync(missing, testToken);

        var failure = (await declare.Should().ThrowAsync<Amqp091BrokerException>()).Which;
        failure.Code.Should().Be(404);
        failure.ClassId.Should().Be(50);
        failure.MethodId.Should().Be(10);
        failure.Message.Should().Contain(missing);
        await channel.Completion;
        channel.IsOpen.Should().BeFalse();
        channel.CloseReason.Should().NotBeNull();
        connection.IsOpen.Should().BeTrue();
        await other.QueueDeclareAsync(missing, exclusive: true, cancellationToken: testToken);
        await using var next = await connection.OpenChannelAsync(cancellationToken: testToken);
        next.Number.Should().Be(channel.Number);
        (await next.QueueDeclarePassiveAsync(missing, testToken)).Name.Should().Be(missing);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ExclusiveQueueIsLockedForOtherConnectionsAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var owner = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await using var stranger = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var ownerConnection = await owner.GetConnectionAsync(testToken);
        await using var channel = await ownerConnection.OpenChannelAsync(cancellationToken: testToken);
        var queue = TestClients.CreateName("exclusive");
        await channel.QueueDeclareAsync(queue, exclusive: true, cancellationToken: testToken);
        var strangerConnection = await stranger.GetConnectionAsync(testToken);
        await using var strangerChannel = await strangerConnection.OpenChannelAsync(cancellationToken: testToken);

        var consume = () => strangerChannel.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
            },
            static (
                _,
                _) => ValueTask.CompletedTask,
            testToken);

        (await consume.Should().ThrowAsync<Amqp091BrokerException>()).Which.Code.Should().Be(405);
        strangerConnection.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task StandbyConsumerTakesOverWhenTheExclusiveOneLeavesAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await using var standby = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = TestClients.CreateName("take-over");
        await channel.QueueDeclareAsync(queue, cancellationToken: testToken);
        var options = new Amqp091ConsumerOptions
        {
            Queue = queue,
            Exclusive = true,
        };
        var collector = new MessageCollector();
        var active = await client.ConsumeAsync(
            options,
            static (
                _,
                _) => ValueTask.CompletedTask,
            testToken);

        var subscribing = standby.ConsumeAsync(options, collector.HandleAsync, testToken);
        await Task.Delay(500, testToken);
        subscribing.IsCompleted.Should().BeFalse();
        await active.DisposeAsync();

        await using var consumer = await subscribing.WaitAsync(TimeSpan.FromSeconds(10), testToken);
        await PublishAsync(channel, string.Empty, queue, isRouted: true);
        await collector.WaitForAsync(1);
        await channel.QueueDeleteAsync(queue, cancellationToken: testToken);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConflictingDeclarationFailsWithAPreconditionAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var queue = TestClients.CreateName("conflict");
        await client.ConfigureTopologyAsync(
            async (
                topology,
                token) => await topology.QueueDeclareAsync(
                queue,
                exclusive: true,
                cancellationToken: token),
            testToken);

        var redeclare = () => client.ConfigureTopologyAsync(
            async (
                topology,
                token) => await topology.QueueDeclareAsync(
                queue,
                exclusive: true,
                arguments: new AmqpMap
                {
                    ["x-max-length"] = 5,
                },
                cancellationToken: token),
            testToken);

        (await redeclare.Should().ThrowAsync<Amqp091BrokerException>()).Which.Code.Should().Be(406);
    }

    private static async Task PublishAsync(
        Amqp091Channel channel,
        string exchange,
        string routingKey,
        bool isRouted,
        AmqpMap? headers = null)
    {
        var publish = async () => await channel.PublishAsync(
            exchange,
            routingKey,
            TestClients.Encode("text"),
            new Amqp091Properties
            {
                Headers = headers,
            },
            mandatory: true,
            TestContext.Current.CancellationToken);
        if (isRouted)
        {
            await publish.Should().NotThrowAsync();
            return;
        }

        await publish.Should().ThrowAsync<PublishRejectedException>();
    }
}
