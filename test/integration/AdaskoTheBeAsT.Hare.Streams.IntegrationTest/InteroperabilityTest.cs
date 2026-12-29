using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using RabbitMQ.Stream.Client;
using Xunit;
using Official = RabbitMQ.Stream.Client;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

/// <summary>Exchanges messages with the official client.</summary>
public sealed class InteroperabilityTest : IAsyncLifetime
{
    private readonly BrokerFixture _fixture;
    private readonly StreamClient _client;
    private readonly string _stream = TestClients.NewName();
    private readonly MessageCollector _collector = new();
    private StreamSystem _official = null!;

    public InteroperabilityTest(BrokerFixture fixture)
    {
        _fixture = fixture;
        _client = TestClients.Create(fixture.Broker.StreamEndpoint);
    }

    public async ValueTask InitializeAsync()
    {
        var endpoint = new IPEndPoint(IPAddress.Loopback, _fixture.Broker.StreamEndpoint.Port);
        _official = await StreamSystem.Create(
            new StreamSystemConfig
            {
                UserName = BrokerContainer.UserName,
                Password = BrokerContainer.Password,
                Endpoints = [endpoint],
                AddressResolver = new AddressResolver(endpoint),
            });
        await _client.Topology.CreateStreamAsync(new StreamDefinition(_stream));
    }

    public async ValueTask DisposeAsync()
    {
        await _official.Close();
        await _client.DisposeAsync();
    }

    [Fact(Timeout = 60_000)]
    public async Task ReadsWhatTheOfficialClientPublishedAsync()
    {
        var isFirstStored = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = await _official.CreateRawProducer(
            new RawProducerConfig(_stream)
            {
                ConfirmHandler = confirmation =>
                {
                    if (confirmation.PublishingId == 1)
                    {
                        isFirstStored.TrySetResult();
                    }
                },
            });
        await producer.Send(
            1,
            new Message("plain"u8.ToArray())
            {
                Properties = new Official.AMQP.Properties
                {
                    MessageId = "id-1",
                    Subject = "created",
                },
                ApplicationProperties = new Official.AMQP.ApplicationProperties
                {
                    ["count"] = 7,
                },
            });

        // The official client buffers single messages but sends batches at once, so a batch can overtake them.
        await isFirstStored.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await producer.Send(
            2,
            [.. TestMessages.Bodies(100, "zip").Select(body => new Message(body.ToArray()))],
            CompressionType.Gzip);
        await producer.Send(
            3,
            [.. TestMessages.Bodies(100, "raw").Select(body => new Message(body.ToArray()))],
            CompressionType.None);
        var properties = new ConcurrentQueue<string>();

        await using var consumer = await _client.ConsumeAsync(
            new StreamConsumerOptions(_stream)
            {
                Offset = StreamOffset.First,
            },
            (
                delivery,
                _) =>
            {
                if (delivery.Message.GetProperties() is { } standard)
                {
                    delivery.Message.TryGetApplicationProperty("count"u8, out var count);
                    properties.Enqueue(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"{standard.MessageId.AsString()} {standard.Subject} {count.AsInt64()}"));
                }

                _collector.Add(delivery);
                return ValueTask.CompletedTask;
            },
            TestContext.Current.CancellationToken);

        await _collector.WaitForAsync(201);
        string[] expected = ["plain", .. TestMessages.Texts(100, "zip"), .. TestMessages.Texts(100, "raw")];
        _collector.Texts.Should().Equal(expected);
        properties.Should().Equal("id-1 created 7");
        await producer.Close();
    }

    [Fact(Timeout = 60_000)]
    public async Task TheOfficialClientReadsWhatWasPublishedAsync()
    {
        await using var producer = await _client.CreateProducerAsync(
            new StreamProducerOptions(_stream),
            TestContext.Current.CancellationToken);
        await producer.PublishAsync(
            new StreamOutgoingMessage(
                new AmqpMessage(TestMessages.Body("plain"))
                {
                    Properties = new AmqpProperties
                    {
                        MessageId = "id-1",
                        Subject = "created",
                    },
                    ApplicationProperties = [with([new KeyValuePair<string, AmqpValue>("count", 7)])],
                }));
        await producer.PublishCompressedBatchAsync(
            TestMessages.Bodies(100, "zip").Select(body => new StreamOutgoingMessage(body)).ToArray(),
            StreamCompression.GZip);
        await producer.PublishBatchAsync(TestMessages.Bodies(100, "raw"));
        var received = new ConcurrentQueue<string>();
        var consumer = await _official.CreateRawConsumer(
            new RawConsumerConfig(_stream)
            {
                OffsetSpec = default(OffsetTypeFirst),
                MessageHandler = (
                    _,
                    _,
                    message) =>
                {
                    var properties = message.Properties is null
                        ? string.Empty
                        : $" {message.Properties.MessageId} {message.Properties.Subject} {message.ApplicationProperties["count"]}";
                    received.Enqueue(Encoding.UTF8.GetString(ToArray(message)) + properties);
                    return Task.CompletedTask;
                },
            });

        await Eventually.TrueAsync(() => received.Count >= 201, "all messages arrived");
        string[] expected =
            ["plain id-1 created 7", .. TestMessages.Texts(100, "zip"), .. TestMessages.Texts(100, "raw")];
        received.Should().Equal(expected);
        await consumer.Close();
    }

    [Fact(Timeout = 60_000)]
    public async Task SharesStoredOffsetsAndPublishingIdsAsync()
    {
        await _official.StoreOffset("reader", _stream, 5);
        while (await _client.Offsets.QueryOffsetAsync("reader", _stream) != 5)
        {
            await Task.Delay(50, TestContext.Current.CancellationToken);
        }

        await _client.Offsets.StoreOffsetAsync("reader", _stream, 9);
        (await _official.QueryOffset("reader", _stream)).Should().Be(9);

        await using var producer = await _client.CreateProducerAsync(
            new StreamProducerOptions(_stream)
            {
                Name = "importer",
            });
        await producer.PublishBatchAsync(TestMessages.Bodies(3));
        (await _official.QuerySequence("importer", _stream)).Should().Be(3);
    }

    [Fact(Timeout = 60_000)]
    public async Task ChoosesTheSamePartitionsAsTheOfficialClientAsync()
    {
        string[] partitions = ["a", "b", "c", "d", "e", "f", "g"];
        var topology = _client.Topology;
        var router = new HashPartitionRouter();
        var official = new HashRoutingMurmurStrategy(message => Encoding.UTF8.GetString(ToArray(message)));
        var random = new Random(1);
        for (var i = 0; i < 500; i++)
        {
            var key = string.Concat(Enumerable.Range(0, random.Next(1, 40)).Select(_ => (char)random.Next(33, 500)));

            var chosen = await router.RouteAsync(
                new PartitionRoutingContext("super", key, partitions, topology),
                TestContext.Current.CancellationToken);

            (await official.Route(new Message(Encoding.UTF8.GetBytes(key)), [.. partitions]))
                .Should()
                .Equal(chosen.ToArray());
        }
    }

    private static byte[] ToArray(Message message) => System.Buffers.BuffersExtensions.ToArray(message.Data.Contents);
}
