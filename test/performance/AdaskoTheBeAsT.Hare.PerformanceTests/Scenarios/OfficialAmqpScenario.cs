using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.OfficialClients;
using RabbitMQ.AMQP.Client;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

public sealed class OfficialAmqpScenario : IBatchPublishingScenario
{
    private const string QueueName = "benchmark-amqp-official";
    private const int Credit = 256;

    private IEnvironment? _environment;
    private IConnection? _connection;
    private IQueueSpecification? _queue;
    private IPublisher? _publisher;
    private IConsumer? _consumer;

    public string Destination => QueueName;

    private IConnection Connection => _connection ?? throw NotOpen();

    private IQueueSpecification Queue => _queue ?? throw NotOpen();

    private IPublisher Publisher => _publisher ?? throw NotOpen();

    public Task OpenAsync(BrokerContainer broker)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return OpenAsync(broker.AmqpEndpoint);
    }

    public async Task OpenAsync(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        _environment = OfficialAmqp.CreateEnvironment(endpoint);
        _connection = await _environment.CreateConnectionAsync();
        _queue = _connection.Management().Queue(QueueName).Type(QueueType.CLASSIC);
        await _queue.DeclareAsync();
        _publisher = await _connection.PublisherBuilder().Queue(QueueName).BuildAsync();
    }

    public Task ClearAsync() => Queue.PurgeAsync();

    public Task PublishAsync(
        int count,
        byte[] body)
    {
        var publisher = Publisher;
        return ConcurrentPublishing.RunAsync(count, () => OfficialAmqp.PublishAsync(publisher, body));
    }

    public Task PublishOneByOneAsync(
        int count,
        byte[] body)
    {
        var publisher = Publisher;
        return ConcurrentPublishing.PublishAsync(count, () => OfficialAmqp.PublishAsync(publisher, body));
    }

    /// <summary>Starts many publishes and waits for all of them, as the documentation of the client suggests.</summary>
    public Task PublishBatchesAsync(
        int count,
        byte[] body)
    {
        var publisher = Publisher;
        return BatchPublishing.RunAsync(
            count,
            () => BatchPublishing.PublishTogetherAsync(() => OfficialAmqp.PublishAsync(publisher, body)));
    }

    public async Task StartConsumerAsync(
        Countdown countdown,
        Action<ReadOnlyMemory<byte>>? inspect = null)
    {
        ArgumentNullException.ThrowIfNull(countdown);
        _consumer = await Connection.ConsumerBuilder()
            .Queue(QueueName)
            .InitialCredits(Credit)
            .MessageHandler((
                context,
                message) =>
            {
                inspect?.Invoke(message.Body());
                context.Accept();
                countdown.Signal();
                return Task.CompletedTask;
            })
            .BuildAndStartAsync();
    }

    public async Task StopConsumingAsync()
    {
        if (_consumer is not null)
        {
            await _consumer.CloseAsync();
            _consumer.Dispose();
            _consumer = null;
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopConsumingAsync();
        if (_publisher is not null)
        {
            await _publisher.CloseAsync();
            _publisher.Dispose();
        }

        if (_queue is not null)
        {
            await _queue.DeleteAsync();
        }

        if (_connection is not null)
        {
            await _connection.CloseAsync();
            _connection.Dispose();
        }

        if (_environment is not null)
        {
            await _environment.CloseAsync();
        }
    }

    private static InvalidOperationException NotOpen() => new("The scenario is not open.");
}
