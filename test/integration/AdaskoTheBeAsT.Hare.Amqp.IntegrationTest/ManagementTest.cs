using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.IntegrationTest;

public sealed class ManagementTest
{
    private const int TestTimeout = 60_000;

    private readonly BrokerFixture _fixture;

    public ManagementTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(AmqpQueueType.Classic)]
    [InlineData(AmqpQueueType.Quorum)]
    [InlineData(AmqpQueueType.Stream)]
    public async Task QueueOfEveryTypeIsDeclaredReadAndDeletedAsync(AmqpQueueType type)
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var name = TestClients.CreateName("declare /%ü;=");
        var definition = new AmqpQueueDefinition
        {
            Name = name,
            Type = type,
        };

        var declared = await client.Management.DeclareQueueAsync(definition);
        var repeated = await client.Management.DeclareQueueAsync(definition);
        var found = await client.Management.GetQueueAsync(name);
        var removed = await client.Management.DeleteQueueAsync(name);

        declared.Name.Should().Be(name);
        declared.Type.Should().Be(type);
        declared.IsDurable.Should().BeTrue();
        declared.Leader.Should().NotBeNullOrEmpty();
        repeated.Name.Should().Be(name);
        found.Should().NotBeNull();
        found.Replicas.Should().NotBeEmpty();
        found.Arguments["x-queue-type"].AsString().Should().Be(declared.Arguments["x-queue-type"].AsString());
        removed.Should().Be(0);
        (await client.Management.GetQueueAsync(name)).Should().BeNull();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ArgumentsReachTheBrokerAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var quorum = await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = TestClients.CreateName("arguments"),
                Type = AmqpQueueType.Quorum,
                MessageTimeToLive = TimeSpan.FromMinutes(5),
                Expires = TimeSpan.FromMinutes(10),
                MaxLength = 1000,
                MaxLengthBytes = 1_000_000,
                Overflow = AmqpQueueOverflow.RejectPublish,
                DeadLetterExchange = string.Empty,
                DeadLetterRoutingKey = "dead",
                DeliveryLimit = 7,
                IsSingleActiveConsumer = true,
                Arguments = new AmqpMap
                {
                    ["x-dead-letter-strategy"] = "at-least-once",
                },
            });
        var stream = await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = TestClients.CreateName("arguments"),
                Type = AmqpQueueType.Stream,
                MaxAge = TimeSpan.FromHours(1),
                MaxSegmentSizeBytes = 1_000_000,
            });

        quorum.Arguments["x-message-ttl"].AsInt64().Should().Be(300_000);
        quorum.Arguments["x-delivery-limit"].AsInt64().Should().Be(7);
        quorum.Arguments["x-overflow"].AsString().Should().Be("reject-publish");
        quorum.Arguments["x-single-active-consumer"].AsBoolean().Should().BeTrue();
        quorum.Arguments["x-dead-letter-strategy"].AsString().Should().Be("at-least-once");
        stream.Arguments["x-max-age"].AsString().Should().Be("3600s");
        await client.Management.DeleteQueueAsync(quorum.Name);
        await client.Management.DeleteQueueAsync(stream.Name);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ExclusiveQueueWithoutNameGetsOneAndLivesWithTheConnectionAsync()
    {
        await using var observer = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await observer.ConnectAsync(TestContext.Current.CancellationToken);
        string name;
        await using (var client = TestClients.Create(_fixture.Broker.AmqpEndpoint))
        {
            var queue = await client.Management.DeclareQueueAsync(
                new AmqpQueueDefinition
                {
                    IsExclusive = true,
                });
            name = queue.Name;
            queue.IsExclusive.Should().BeTrue();
            name.Should().StartWith("hare.gen-");
        }

        (await observer.Management.GetQueueAsync(name)).Should().BeNull();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task DifferentSettingsForAnExistingQueueAreRefusedAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var name = TestClients.CreateName("conflict");
        await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = name,
            });

        var conflict = () => client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = name,
                MaxLength = 5,
            });

        var exception = (await conflict.Should().ThrowAsync<BrokerException>()).Which;
        exception.Code.Should().Be(409);
        exception.IsTransient.Should().BeFalse();

        // The error did not break the management link.
        (await client.Management.DeleteQueueAsync(name)).Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PurgeReturnsTheNumberOfMessagesAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var name = TestClients.CreateName("purge");
        await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = name,
            });
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(name),
            });
        await publisher.PublishBatchAsync([new byte[1], new byte[2], new byte[3]]);

        (await client.Management.PurgeQueueAsync(name)).Should().Be(3);
        await publisher.PublishAsync(new byte[1]);
        (await client.Management.DeleteQueueAsync(name)).Should().Be(1);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task BindingsWithAndWithoutArgumentsAreCreatedAndRemovedAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var management = client.Management;
        var queue = TestClients.CreateName("bind /&=;q");
        var topic = TestClients.CreateName("bind /&=;t");
        var headers = TestClients.CreateName("bind-headers");
        await management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = queue,
            });
        await management.DeclareExchangeAsync(
            new AmqpExchangeDefinition(topic)
            {
                Type = AmqpExchangeType.Topic,
            });
        await management.DeclareExchangeAsync(
            new AmqpExchangeDefinition(topic)
            {
                Type = AmqpExchangeType.Topic,
            });
        await management.DeclareExchangeAsync(
            new AmqpExchangeDefinition(headers)
            {
                Type = AmqpExchangeType.Headers,
            });
        var arguments = new AmqpMap
        {
            ["x-match"] = "all",
            ["kind"] = "invoice",
        };
        var others = new AmqpMap
        {
            ["x-match"] = "all",
            ["kind"] = "order",
        };

        await management.BindQueueAsync(queue, topic, "a.# &=;/ü");
        await management.BindQueueAsync(queue, headers, arguments: arguments);
        await management.BindQueueAsync(queue, headers, arguments: others);
        await management.BindExchangeAsync(headers, topic, "x.*");
        (await CountBindingsAsync(queue)).Should().Be(4);

        await management.UnbindQueueAsync(queue, headers, arguments: arguments);
        (await CountBindingsAsync(queue)).Should().Be(3);
        await management.UnbindQueueAsync(queue, headers, arguments: arguments);
        await management.UnbindQueueAsync(queue, topic, "a.# &=;/ü");
        await management.UnbindExchangeAsync(headers, topic, "x.*");
        (await CountBindingsAsync(queue)).Should().Be(2);

        await management.DeleteExchangeAsync(headers);
        await management.DeleteExchangeAsync(topic);
        await management.DeleteQueueAsync(queue);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task BindingToAMissingExchangeIsRefusedAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var name = TestClients.CreateName("bind-missing");
        await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = name,
            });

        var bind = () => client.Management.BindQueueAsync(name, "no-such-exchange", "key");

        (await bind.Should().ThrowAsync<BrokerException>()).Which.Code.Should().Be(400);
        await client.Management.DeleteQueueAsync(name);
    }

    /// <summary>Counts the bindings of the queue, the one of the default exchange included.</summary>
    private async Task<int> CountBindingsAsync(string queue)
    {
        var lines = (await _fixture.Broker.RunCtlAsync(
            "list_bindings",
            "destination_name",
            "--no-table-headers")).Split('\n');
        var count = 0;
        foreach (var line in lines)
        {
            count += line.Trim().Equals(queue, StringComparison.Ordinal) ? 1 : 0;
        }

        return count;
    }
}
