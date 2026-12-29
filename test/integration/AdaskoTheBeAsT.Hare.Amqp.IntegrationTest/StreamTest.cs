using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.IntegrationTest;

public sealed class StreamTest
{
    private const int TestTimeout = 60_000;
    private const int MessageCount = 100;

    private readonly BrokerFixture _fixture;

    public StreamTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConsumerStartsAtTheOffsetAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var stream = await CreateFilledStreamAsync(client);

        (await ReadOffsetsAsync(
                client,
                new AmqpConsumerOptions(stream)
                {
                    StreamOffset = AmqpStreamOffset.First,
                }))
            .Should()
            .Equal(Enumerable.Range(0, MessageCount).Select(i => (long)i));
        (await ReadOffsetsAsync(
                client,
                new AmqpConsumerOptions(stream)
                {
                    StreamOffset = AmqpStreamOffset.FromOffset(60),
                }))
            .Should()
            .Equal(Enumerable.Range(60, 40).Select(i => (long)i));
        (await ReadOffsetsAsync(
                client,
                new AmqpConsumerOptions(stream)
                {
                    StreamOffset = AmqpStreamOffset.FromTimestamp(DateTimeOffset.UtcNow.AddHours(-1)),
                }))
            .Should()
            .HaveCount(MessageCount);
        (await ReadOffsetsAsync(
                client,
                new AmqpConsumerOptions(stream)
                {
                    StreamOffset = AmqpStreamOffset.FromAge(TimeSpan.FromHours(1)),
                }))
            .Should()
            .HaveCount(MessageCount);
        (await ReadOffsetsAsync(
                client,
                new AmqpConsumerOptions(stream)
                {
                    StreamOffset = AmqpStreamOffset.Last,
                }))
            .Should()
            .Contain(MessageCount - 1);
        await client.Management.DeleteQueueAsync(stream);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task FilterValuesSkipOtherBlocksAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var stream = await CreateFilledStreamAsync(client);
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(stream),
            });
        await publisher.PublishAsync(
            new AmqpMessage("filtered"u8.ToArray())
            {
                MessageAnnotations = new AmqpMap
                {
                    ["x-stream-filter-value"] = "invoices",
                },
            });

        var filtered = await ReadOffsetsAsync(
            client,
            new AmqpConsumerOptions(stream)
            {
                StreamOffset = AmqpStreamOffset.First,
                StreamFilter = ["invoices", "orders"],
            });
        var withUnfiltered = await ReadOffsetsAsync(
            client,
            new AmqpConsumerOptions(stream)
            {
                StreamOffset = AmqpStreamOffset.First,
                StreamFilter = ["invoices"],
                MatchUnfiltered = true,
            });

        filtered.Should().Equal(MessageCount);
        withUnfiltered.Should().HaveCount(MessageCount + 1);
        await client.Management.DeleteQueueAsync(stream);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PropertyFiltersSelectMessagesAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        Assert.SkipUnless(
            await BrokerVersions.IsAtLeastAsync(client, BrokerVersions.PropertyFilters),
            "Property filters need RabbitMQ 4.1.");
        var stream = await CreateFilledStreamAsync(client);

        var bySubject = await ReadOffsetsAsync(
            client,
            new AmqpConsumerOptions(stream)
            {
                StreamOffset = AmqpStreamOffset.First,
                PropertiesFilter = new AmqpMap
                {
                    ["subject"] = "&p:odd",
                },
            });
        var byNumber = await ReadOffsetsAsync(
            client,
            new AmqpConsumerOptions(stream)
            {
                StreamOffset = AmqpStreamOffset.First,
                ApplicationPropertiesFilter = new AmqpMap
                {
                    ["rest"] = 3,
                },
            });

        bySubject.Should().Equal(Enumerable.Range(0, MessageCount).Where(i => i % 2 == 1).Select(i => (long)i));
        byNumber.Should().Equal(Enumerable.Range(0, MessageCount).Where(i => i % 10 == 3).Select(i => (long)i));
        await client.Management.DeleteQueueAsync(stream);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SqlFilterSelectsMessagesOrReportsThatTheBrokerIsTooOldAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var stream = await CreateFilledStreamAsync(client);
        var options = new AmqpConsumerOptions(stream)
        {
            StreamOffset = AmqpStreamOffset.First,
            SqlFilter = "rest > 7 AND properties.subject LIKE 'odd%'",
        };

        if (await BrokerVersions.IsAtLeastAsync(client, BrokerVersions.SqlFilters))
        {
            (await ReadOffsetsAsync(client, options)).Should()
                .Equal(Enumerable.Range(0, MessageCount).Where(i => i % 10 == 9).Select(i => (long)i));
        }
        else
        {
            var consume = () => ReadOffsetsAsync(client, options);
            (await consume.Should().ThrowAsync<BrokerException>()).Which.Condition
                .Should()
                .Be("amqp:not-implemented");
        }

        await client.Management.DeleteQueueAsync(stream);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task FilterThatTheBrokerIgnoresIsAnErrorAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var stream = await CreateFilledStreamAsync(client);

        var consume = () => client.ConsumeAsync(
            new AmqpConsumerOptions(stream)
            {
                PropertiesFilter = new AmqpMap
                {
                    ["no-such-property"] = "value",
                },
            },
            new MessageCollector().HandleAsync);

        (await consume.Should().ThrowAsync<BrokerException>()).Which.Message.Should().Contain("properties-filter");
        await client.Management.DeleteQueueAsync(stream);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConsumerGoesOnAfterTheLastMessageWhenTheConnectionIsLostAsync()
    {
        await using var proxy = FaultProxy.Start(_fixture.Broker.AmqpEndpoint);
        await using var client = TestClients.Create(proxy.Endpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var stream = await CreateFilledStreamAsync(client);
        var offsets = new ConcurrentQueue<long>();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(stream)
            {
                StreamOffset = AmqpStreamOffset.First,
                Credit = 10,
            },
            async (
                delivery,
                cancellationToken) =>
            {
                offsets.Enqueue(delivery.StreamOffset!.Value);
                await Task.Delay(5, cancellationToken);
            });
        await Eventually.TrueAsync(() => offsets.Count > 20, "some messages arrived");

        proxy.KillConnections().Should().Be(1);

        await Eventually.TrueAsync(() => offsets.Contains(MessageCount - 1), "the last message arrived");
        offsets.Should().Equal(Enumerable.Range(0, MessageCount).Select(i => (long)i));
    }

    private static async Task<long[]> ReadOffsetsAsync(
        AmqpClient client,
        AmqpConsumerOptions options)
    {
        var offsets = new ConcurrentQueue<long>();
        await using var consumer = await client.ConsumeAsync(
            options,
            (
                delivery,
                _) =>
            {
                offsets.Enqueue(delivery.StreamOffset!.Value);
                return ValueTask.CompletedTask;
            });
        var count = -1;
        while (offsets.IsEmpty
               || count != offsets.Count)
        {
            count = offsets.Count;
            await Task.Delay(300);
        }

        return [.. offsets];
    }

    private static async Task<string> CreateFilledStreamAsync(AmqpClient client)
    {
        var name = TestClients.CreateName("stream");
        await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = name,
                Type = AmqpQueueType.Stream,
            });
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(name),
            });
        await publisher.PublishBatchAsync(
            Enumerable.Range(0, MessageCount)
                .Select(i => new AmqpMessage("stream message"u8.ToArray())
                {
                    Properties = new AmqpProperties
                    {
                        Subject = string.Create(CultureInfo.InvariantCulture, $"{(i % 2 == 1 ? "odd" : "even")}-{i}"),
                    },
                    ApplicationProperties = new AmqpMap
                    {
                        ["rest"] = i % 10,
                    },
                })
                .ToArray());
        return name;
    }
}
