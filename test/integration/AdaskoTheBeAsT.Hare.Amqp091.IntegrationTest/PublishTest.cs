using System;
using System.Globalization;
using System.Linq;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest;

public sealed class PublishTest
{
    private const int TestTimeout = 120_000;

    private readonly BrokerFixture _fixture;

    public PublishTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConfirmedMessagesAreInTheQueueInOrderAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);
        var texts = Enumerable.Range(0, 500).Select(static i => i.ToString(CultureInfo.InvariantCulture)).ToArray();
        var batch = texts
            .Select(text => new Amqp091OutgoingMessage(string.Empty, queue, TestClients.Encode(text)))
            .ToArray();

        await channel.PublishAsync(string.Empty, queue, TestClients.Encode("first"), cancellationToken: testToken);
        await channel.PublishAsync(batch, testToken);

        (await channel.QueueDeclarePassiveAsync(queue, testToken)).MessageCount.Should().Be(501);
        var collector = new MessageCollector();
        await using var consumer = await channel.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
            },
            collector.HandleAsync,
            testToken);
        await collector.WaitForAsync(501);
        collector.Texts.Should().Equal(texts.Prepend("first"));
    }

    [Fact(Timeout = TestTimeout)]
    public async Task BodiesAroundTheFrameSizeArriveUnchangedAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);
        var full = connection.MaxFrameSize - 8;
        foreach (var size in new[]
                 {
                     0,
                     1,
                     full - 1,
                     full,
                     full + 1,
                     2 * full,
                     5_000_000,
                 })
        {
            var body = RandomNumberGenerator.GetBytes(size);

            await channel.PublishAsync(string.Empty, queue, body, cancellationToken: testToken);

            var result = await channel.GetAsync(queue, noAck: true, testToken);
            result.Should().NotBeNull();
            result.Body.Span.SequenceEqual(body).Should().BeTrue();
        }
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ManyPublishersShareOneChannelAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        var queue = TestClients.CreateName("shared");
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConfigureTopologyAsync(
            async (
                topology,
                token) => await topology.QueueDeclareAsync(queue, cancellationToken: token),
            testToken);
        await using var publisher = client.CreatePublisher(
            new Amqp091PublisherOptions
            {
                MaxUnconfirmed = 100,
            });
        var body = TestClients.Encode("text");

        await Task.WhenAll(
            Enumerable.Range(0, 16)
                .Select(async _ =>
                {
                    for (var i = 0; i < 250; i++)
                    {
                        await publisher.PublishAsync(string.Empty, queue, body, cancellationToken: testToken);
                    }
                }));

        long count = 0;
        await client.ConfigureTopologyAsync(
            async (
                topology,
                token) => count = await topology.QueueDeleteAsync(queue, cancellationToken: token),
            testToken);
        count.Should().Be(4000);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task UnroutableMandatoryMessageIsReturnedAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);
        var missing = TestClients.CreateName("missing");
        var body = TestClients.Encode("text");

        var publish = async () =>
            await channel.PublishAsync(string.Empty, missing, body, mandatory: true, cancellationToken: testToken);
        var publishBatch = async () => await channel.PublishAsync(
            new[]
            {
                new Amqp091OutgoingMessage(string.Empty, queue, body, Mandatory: true),
                new Amqp091OutgoingMessage(string.Empty, missing, body, Mandatory: true),
                new Amqp091OutgoingMessage(string.Empty, queue, body, Mandatory: true),
            },
            testToken);

        var returned = (await publish.Should().ThrowAsync<Amqp091MessageReturnedException>()).Which;
        returned.ReplyCode.Should().Be(312);
        returned.ReplyText.Should().Be("NO_ROUTE");
        returned.RoutingKey.Should().Be(missing);
        await publishBatch.Should().ThrowAsync<Amqp091MessageReturnedException>();
        await channel.PublishAsync(string.Empty, queue, body, mandatory: true, cancellationToken: testToken);
        await channel.PublishAsync(string.Empty, missing, body, cancellationToken: testToken);
        (await channel.QueueDeclarePassiveAsync(queue, testToken)).MessageCount.Should().Be(3);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task FullQueueRejectsAMessageAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(
            channel,
            new AmqpMap
            {
                ["x-max-length"] = 1,
                ["x-overflow"] = "reject-publish",
            });
        var body = TestClients.Encode("text");

        var fill = async () =>
        {
            for (var i = 0; i < 100; i++)
            {
                await channel.PublishAsync(string.Empty, queue, body, cancellationToken: testToken);
            }
        };

        (await fill.Should().ThrowAsync<PublishRejectedException>())
            .Which.Should()
            .NotBeOfType<Amqp091MessageReturnedException>();
        channel.IsOpen.Should().BeTrue();
        (await channel.QueuePurgeAsync(queue, testToken)).Should().BePositive();
        await channel.PublishAsync(string.Empty, queue, body, cancellationToken: testToken);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task TransactionKeepsOnlyCommittedMessagesAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(
            new Amqp091ChannelOptions
            {
                PublisherConfirms = false,
            },
            testToken);
        var queue = await DeclareAsync(channel);
        await channel.TxSelectAsync(testToken);

        await channel.PublishAsync(string.Empty, queue, TestClients.Encode("lost"), cancellationToken: testToken);
        await channel.TxRollbackAsync(testToken);
        await channel.PublishAsync(string.Empty, queue, TestClients.Encode("kept"), cancellationToken: testToken);
        await channel.TxCommitAsync(testToken);

        var result = await channel.GetAsync(queue, noAck: true, testToken);
        TestClients.Decode(result!.Body).Should().Be("kept");
        result.MessageCount.Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task MissingExchangeClosesOnlyTheChannelAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        await using var other = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(other);
        var missing = TestClients.CreateName("missing");
        var body = TestClients.Encode("text");

        var publish = async () => await channel.PublishAsync(missing, queue, body, cancellationToken: testToken);

        (await publish.Should().ThrowAsync<Amqp091BrokerException>()).Which.Code.Should().Be(404);
        channel.IsOpen.Should().BeFalse();
        await publish.Should().ThrowAsync<ConnectionClosedException>();
        connection.IsOpen.Should().BeTrue();
        await other.PublishAsync(string.Empty, queue, body, mandatory: true, cancellationToken: testToken);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PublisherGoesOnAfterTheBrokerRefusedAMessageAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);
        await using var publisher = client.CreatePublisher();
        var missing = TestClients.CreateName("missing");
        var body = TestClients.Encode("text");

        var publishToMissing = async () =>
            await publisher.PublishAsync(missing, queue, body, cancellationToken: testToken);
        var publishTooLarge = async () =>
            await publisher.PublishAsync(string.Empty, queue, new byte[17 * 1024 * 1024], cancellationToken: testToken);

        (await publishToMissing.Should().ThrowAsync<Amqp091BrokerException>()).Which.Code.Should().Be(404);
        await publisher.PublishAsync(string.Empty, queue, body, mandatory: true, cancellationToken: testToken);

        // The default limit of RabbitMQ 4 is 16 MiB.
        (await publishTooLarge.Should().ThrowAsync<Amqp091BrokerException>()).Which.Code.Should().Be(406);
        await publisher.PublishAsync(string.Empty, queue, body, mandatory: true, cancellationToken: testToken);
        connection.IsOpen.Should().BeTrue();
    }

    private static async Task<string> DeclareAsync(
        Amqp091Channel channel,
        AmqpMap? arguments = null)
    {
        var queue = TestClients.CreateName("publish");
        await channel.QueueDeclareAsync(
            queue,
            exclusive: true,
            arguments: arguments,
            cancellationToken: TestContext.Current.CancellationToken);
        return queue;
    }
}
