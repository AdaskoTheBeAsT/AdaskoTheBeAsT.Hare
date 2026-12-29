using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.IntegrationTest;

public sealed class PublishTest
{
    private const int TestTimeout = 60_000;

    private readonly BrokerFixture _fixture;

    public PublishTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ManyConcurrentMessagesAreConfirmedAndArriveOnceAsync()
    {
        const int count = 20_000;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Quorum);
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(queue),
            });
        var texts = Enumerable.Range(0, count).Select(i => i.ToString(CultureInfo.InvariantCulture)).ToArray();

        await Task.WhenAll(texts.Select(text => publisher.PublishAsync(Encoding.UTF8.GetBytes(text)).AsTask()));

        var collector = new MessageCollector();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue)
            {
                Credit = 1000,
            },
            collector.HandleAsync);
        await collector.WaitForAsync(count);
        collector.Texts.Order(StringComparer.Ordinal).Should().Equal(texts.Order(StringComparer.Ordinal));
        await consumer.DisposeAsync();
        (await client.Management.DeleteQueueAsync(queue)).Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task AllSectionsOfAMessageArriveAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Quorum);
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(queue),
            });
        var received = new TaskCompletionSource<AmqpMessageView>();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue),
            (
                delivery,
                _) =>
            {
                received.SetResult(AmqpMessageView.Parse(delivery.Message.Encoded.ToArray()));
                return ValueTask.CompletedTask;
            });
        var id = Guid.NewGuid();

        await publisher.PublishAsync(
            new AmqpMessage("body"u8.ToArray())
            {
                Header = new AmqpHeader
                {
                    Durable = true,
                    Priority = 7,
                },
                MessageAnnotations = new AmqpMap
                {
                    ["x-note"] = 5,
                },
                Properties = new AmqpProperties
                {
                    MessageId = id,
                    Subject = "subject",
                    ContentType = "text/plain",
                },
                ApplicationProperties = new AmqpMap
                {
                    ["price"] = 12.5,
                    ["name"] = "ü",
                },
            });

        var message = await received.Task.WaitAsync(TimeSpan.FromSeconds(20));
        message.Body.ToArray().Should().Equal("body"u8.ToArray());
        message.GetProperties()!.MessageId.AsGuid().Should().Be(id);
        message.GetProperties()!.Subject.Should().Be("subject");
        message.GetHeader()!.Priority.Should().Be(7);
        message.GetHeader()!.Durable.Should().BeTrue();
        message.GetApplicationProperties()!["price"].AsDouble().Should().Be(12.5);
        message.GetApplicationProperties()!["name"].AsString().Should().Be("ü");
        message.GetMessageAnnotations()!["x-note"].AsInt64().Should().Be(5);
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(512)]
    [InlineData(128 * 1024)]
    public async Task LargeMessagesAreSplitAndJoinedAsync(int maxFrameSize)
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint, maxFrameSize: maxFrameSize);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Classic);
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(queue),
            });
        int[] sizes = [0, 1, 255, 256, 400, 480, 1000, 100_000, 131_072, 5_000_000];
        var bodies = sizes.Select(RandomNumberGenerator.GetBytes).ToArray();
        var received = new List<byte[]>();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue),
            (
                delivery,
                _) =>
            {
                received.Add(delivery.Body.ToArray());
                return ValueTask.CompletedTask;
            });

        await publisher.PublishBatchAsync(bodies.Select(body => (ReadOnlyMemory<byte>)body).ToArray());

        await Eventually.TrueAsync(() => received.Count == sizes.Length, "all arrived", TimeSpan.FromSeconds(30));
        received.Zip(
                bodies,
                (
                    left,
                    right) => left.AsSpan().SequenceEqual(right))
            .Should()
            .NotContain(isEqual => !isEqual);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task MessageThatTheBrokerDoesNotAcceptFailsLocallyAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Classic);
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(queue),
            });

        var publish = async () => await publisher.PublishAsync(new byte[17 * 1024 * 1024]);

        await publish.Should().ThrowAsync<ArgumentException>();
        await publisher.PublishAsync(new byte[1]);
        (await client.Management.DeleteQueueAsync(queue)).Should().Be(1);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task MessageWithoutAQueueIsReleasedAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Exchange("amq.direct", "nobody listens"),
            });

        var publish = async () => await publisher.PublishAsync("lost"u8.ToArray());

        (await publish.Should().ThrowAsync<AmqpPublishRejectedException>()).Which.Outcome
            .Should()
            .Be(AmqpOutcome.Released);
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(AmqpQueueType.Classic)]
    [InlineData(AmqpQueueType.Quorum)]
    public async Task FullQueueRejectsMessagesAsync(AmqpQueueType type)
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = (await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = TestClients.CreateName("full"),
                Type = type,
                MaxLength = 1,
                Overflow = AmqpQueueOverflow.RejectPublish,
            })).Name;
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(queue),
            });
        AmqpPublishRejectedException? rejection = null;
        for (var i = 0; i < 100 && rejection is null; i++)
        {
            try
            {
                await publisher.PublishAsync("one"u8.ToArray());
            }
            catch (AmqpPublishRejectedException exception)
            {
                rejection = exception;
            }
        }

        rejection.Should().NotBeNull();
        rejection.Outcome.Should().Be(AmqpOutcome.Rejected);
        if (await BrokerVersions.IsAtLeastAsync(client, BrokerVersions.RejectionDetails))
        {
            rejection.Queue.Should().Be(queue);
            rejection.Reason.Should().Be("maxlen");
        }

        await client.Management.DeleteQueueAsync(queue);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task AddressPerMessageIsUsedAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Classic);
        await using var publisher = await client.CreatePublisherAsync(new AmqpPublisherOptions());
        var valid = new AmqpMessage("anonymous"u8.ToArray())
        {
            Properties = new AmqpProperties
            {
                To = AmqpAddress.Queue(queue).ToString(),
            },
        };

        await publisher.PublishAsync(valid);
        valid.Properties.To = AmqpAddress.Exchange("no-such-exchange", "key").ToString();
        var missing = async () => await publisher.PublishAsync(valid);

        (await missing.Should().ThrowAsync<AmqpPublishRejectedException>()).Which.Condition
            .Should()
            .Be("amqp:not-found");
        (await client.Management.DeleteQueueAsync(queue)).Should().Be(1);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task MissingExchangeFailsWhenThePublisherIsCreatedAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);

        var create = () => client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Exchange("no-such-exchange", "key"),
            });

        (await create.Should().ThrowAsync<BrokerException>()).Which.Condition.Should().Be("amqp:not-found");
    }

    private static async Task<string> DeclareAsync(
        AmqpClient client,
        AmqpQueueType type)
    {
        var name = TestClients.CreateName("publish");
        await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = name,
                Type = type,
            });
        return name;
    }
}
