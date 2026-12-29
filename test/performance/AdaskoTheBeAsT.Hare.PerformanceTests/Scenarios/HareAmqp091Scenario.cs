using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

public sealed class HareAmqp091Scenario : IBatchPublishingScenario
{
    private const string QueueName = "benchmark-091-hare";
    private const ushort Prefetch = 256;

    private Amqp091Client? _client;
    private Amqp091Publisher? _publisher;
    private Amqp091Consumer? _consumer;

    public string Destination => QueueName;

    private Amqp091Client Client => _client ?? throw NotOpen();

    private Amqp091Publisher Publisher => _publisher ?? throw NotOpen();

    public Task OpenAsync(BrokerContainer broker)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return OpenAsync(broker.AmqpEndpoint);
    }

    public async Task OpenAsync(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        _client = new Amqp091Client(
            new Amqp091ClientOptions
            {
                Endpoints = [endpoint],
                Credentials = new StaticCredentialsProvider(BrokerContainer.UserName, BrokerContainer.Password),
            });
        await _client.ConfigureTopologyAsync(static async (
                topology,
                cancellationToken) =>
            await topology.QueueDeclareAsync(QueueName, cancellationToken: cancellationToken));
        _publisher = _client.CreatePublisher();
    }

    public Task ClearAsync() =>
        Client.ConfigureTopologyAsync(static async (
                topology,
                cancellationToken) =>
            await topology.QueuePurgeAsync(QueueName, cancellationToken));

    public Task PublishAsync(
        int count,
        byte[] body)
    {
        var publisher = Publisher;
        return ConcurrentPublishing.RunAsync(count, () => publisher.PublishAsync(string.Empty, QueueName, body));
    }

    public Task PublishOneByOneAsync(
        int count,
        byte[] body)
    {
        var publisher = Publisher;
        return ConcurrentPublishing.PublishAsync(count, () => publisher.PublishAsync(string.Empty, QueueName, body));
    }

    public Task PublishBatchesAsync(
        int count,
        byte[] body)
    {
        var publisher = Publisher;
        var batch = Enumerable
            .Repeat(new Amqp091OutgoingMessage(string.Empty, QueueName, body), BatchPublishing.BatchSize)
            .ToArray();
        return BatchPublishing.RunAsync(count, () => publisher.PublishAsync(batch));
    }

    public async Task StartConsumerAsync(
        Countdown countdown,
        Action<ReadOnlyMemory<byte>>? inspect = null)
    {
        ArgumentNullException.ThrowIfNull(countdown);
        _consumer = await Client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = QueueName,
                Prefetch = Prefetch,
            },
            (
                delivery,
                _) =>
            {
                inspect?.Invoke(delivery.Body);
                countdown.Signal();
                return ValueTask.CompletedTask;
            });
    }

    public async Task StopConsumingAsync()
    {
        if (_consumer is not null)
        {
            await _consumer.DisposeAsync();
            _consumer = null;
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopConsumingAsync();
        if (_publisher is not null)
        {
            await _publisher.DisposeAsync();
        }

        if (_client is not null)
        {
            await _client.ConfigureTopologyAsync(static async (
                    topology,
                    cancellationToken) =>
                await topology.QueueDeleteAsync(QueueName, cancellationToken: cancellationToken));
            await _client.DisposeAsync();
        }
    }

    private static InvalidOperationException NotOpen() => new("The scenario is not open.");
}
