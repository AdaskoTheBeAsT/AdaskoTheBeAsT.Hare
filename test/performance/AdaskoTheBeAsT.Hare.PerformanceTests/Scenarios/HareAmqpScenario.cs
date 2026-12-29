using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

public sealed class HareAmqpScenario : IBatchPublishingScenario
{
    private const string QueueName = "benchmark-amqp-hare";
    private const int Credit = 256;

    private AmqpClient? _client;
    private AmqpPublisher? _publisher;
    private AmqpConsumer? _consumer;

    public string Destination => QueueName;

    private AmqpClient Client => _client ?? throw NotOpen();

    private AmqpPublisher Publisher => _publisher ?? throw NotOpen();

    public Task OpenAsync(BrokerContainer broker)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return OpenAsync(broker.AmqpEndpoint);
    }

    public async Task OpenAsync(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        _client = new AmqpClient(
            new AmqpClientOptions
            {
                Endpoints = [endpoint],
                Credentials = new StaticCredentialsProvider(BrokerContainer.UserName, BrokerContainer.Password),
            });
        await _client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = QueueName,
                Type = AmqpQueueType.Classic,
            });
        _publisher = await _client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(QueueName),
            });
    }

    public Task ClearAsync() => Client.Management.PurgeQueueAsync(QueueName);

    public Task PublishAsync(
        int count,
        byte[] body)
    {
        var publisher = Publisher;
        return ConcurrentPublishing.RunAsync(count, () => publisher.PublishAsync(body));
    }

    public Task PublishOneByOneAsync(
        int count,
        byte[] body)
    {
        var publisher = Publisher;
        return ConcurrentPublishing.PublishAsync(count, () => publisher.PublishAsync(body));
    }

    public Task PublishBatchesAsync(
        int count,
        byte[] body)
    {
        var publisher = Publisher;
        ReadOnlyMemory<byte>[] batch =
            [.. Enumerable.Repeat(new ReadOnlyMemory<byte>(body), BatchPublishing.BatchSize)];
        return BatchPublishing.RunAsync(count, () => publisher.PublishBatchAsync(batch));
    }

    public async Task StartConsumerAsync(
        Countdown countdown,
        Action<ReadOnlyMemory<byte>>? inspect = null)
    {
        ArgumentNullException.ThrowIfNull(countdown);
        _consumer = await Client.ConsumeAsync(
            new AmqpConsumerOptions(QueueName)
            {
                Credit = Credit,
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
            await _client.Management.DeleteQueueAsync(QueueName);
            await _client.DisposeAsync();
        }
    }

    private static InvalidOperationException NotOpen() => new("The scenario is not open.");
}
