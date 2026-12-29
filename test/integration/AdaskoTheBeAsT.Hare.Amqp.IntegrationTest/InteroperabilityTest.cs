using System;
using System.Collections.Concurrent;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;
using Official = RabbitMQ.AMQP.Client;

namespace AdaskoTheBeAsT.Hare.Amqp.IntegrationTest;

public sealed class InteroperabilityTest
{
    private const int TestTimeout = 60_000;

    private readonly BrokerFixture _fixture;

    public InteroperabilityTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task OfficialClientReadsMessagesFromHareAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client);
        var official = await ConnectOfficialAsync();
        var received = new ConcurrentQueue<Official.IMessage>();
        var consumer = await official.ConsumerBuilder()
            .Queue(queue)
            .MessageHandler((
                context,
                message) =>
            {
                received.Enqueue(message);
                context.Accept();
                return Task.CompletedTask;
            })
            .BuildAndStartAsync();
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(queue),
            });

        await publisher.PublishAsync(
            new AmqpMessage(new byte[300_000])
            {
                Properties = new AmqpProperties
                {
                    MessageId = "id-1",
                    Subject = "greeting",
                },
                ApplicationProperties = new AmqpMap
                {
                    ["number"] = 42,
                },
            });
        await publisher.PublishAsync("only a body"u8.ToArray());

        await Eventually.TrueAsync(() => received.Count == 2, "the official client got both messages");
        received.TryDequeue(out var first).Should().BeTrue();
        first!.MessageId().Should().Be("id-1");
        first.Subject().Should().Be("greeting");
        first.Property("number").Should().Be(42);
        first.Body().Should().HaveCount(300_000);
        received.TryDequeue(out var second).Should().BeTrue();
        second!.BodyAsString().Should().Be("only a body");
        await consumer.CloseAsync();
        await official.CloseAsync();
        (await client.Management.DeleteQueueAsync(queue)).Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task HareReadsMessagesFromTheOfficialClientAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client);
        var received = new ConcurrentQueue<(string? Subject, long Number, string Text)>();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue),
            (
                delivery,
                _) =>
            {
                var message = delivery.Message;
                message.TryGetApplicationProperty("number"u8, out var number).Should().BeTrue();
                received.Enqueue(
                    (
                        message.GetProperties()?.Subject,
                        number.AsInt64(),
                        Encoding.UTF8.GetString(delivery.Body.Span)));
                return ValueTask.CompletedTask;
            });
        var official = await ConnectOfficialAsync();
        var publisher = await official.PublisherBuilder().Queue(queue).BuildAsync();

        var result = await publisher.PublishAsync(
            new Official.Impl.AmqpMessage("from the official client").Subject("greeting").Property("number", 7));

        result.Outcome.State.Should().Be(Official.OutcomeState.Accepted);
        await Eventually.TrueAsync(() => received.Count == 1, "the message arrived");
        received.Should().Equal(("greeting", 7L, "from the official client"));
        await publisher.CloseAsync();
        await official.CloseAsync();
        await consumer.DisposeAsync();
        (await client.Management.DeleteQueueAsync(queue)).Should().Be(0);
    }

    private static async Task<string> DeclareAsync(AmqpClient client)
    {
        var name = TestClients.CreateName("interop");
        await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = name,
                Type = AmqpQueueType.Quorum,
            });
        return name;
    }

    private Task<Official.IConnection> ConnectOfficialAsync()
    {
        var endpoint = _fixture.Broker.AmqpEndpoint;
        var settings = Official.ConnectionSettingsBuilder.Create()
            .Host(endpoint.Host)
            .Port(endpoint.Port)
            .User(BrokerContainer.UserName)
            .Password(BrokerContainer.Password)
            .Build();
        return Official.Impl.AmqpEnvironment.Create(settings).CreateConnectionAsync();
    }
}
