using System;
using System.Globalization;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest;

/// <summary>Keeps the example of the documentation compiling and working.</summary>
public sealed class UsageExampleTest
{
    private const int TestTimeout = 60_000;

    private readonly BrokerFixture _fixture;

    public UsageExampleTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ExampleSendsAndReceivesAMessageAsync()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var endpoint = _fixture.Broker.AmqpEndpoint;
        var port = endpoint.Port.ToString(CultureInfo.InvariantCulture);
        var uri = new Uri($"amqp://{BrokerContainer.UserName}:{BrokerContainer.Password}@{endpoint.Host}:{port}");
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var client = new Amqp091Client(
            Amqp091ClientOptions.FromUri(uri) with
            {
                ClientName = "orders",
                Topology = static async (
                    topology,
                    token) =>
                {
                    await topology.ExchangeDeclareAsync("orders", Amqp091ExchangeType.Topic, cancellationToken: token);
                    await topology.QueueDeclareAsync("new-orders", cancellationToken: token);
                    await topology.QueueBindAsync("new-orders", "orders", "order.new", cancellationToken: token);
                },
            });
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "new-orders",
                Prefetch = 50,
                Concurrency = 4,
            },
            (
                delivery,
                _) =>
            {
                received.TrySetResult(TestClients.Decode(delivery.Body));
                return ValueTask.CompletedTask;
            },
            cancellationToken);
        await using var publisher = client.CreatePublisher();
        await publisher.PublishAsync(
            "orders",
            "order.new",
            "{\"id\":1}"u8.ToArray(),
            new Amqp091Properties
            {
                ContentType = "application/json",
                Persistent = true,
            },
            mandatory: true,
            cancellationToken);

        (await received.Task.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken)).Should().Be("{\"id\":1}");
    }
}
