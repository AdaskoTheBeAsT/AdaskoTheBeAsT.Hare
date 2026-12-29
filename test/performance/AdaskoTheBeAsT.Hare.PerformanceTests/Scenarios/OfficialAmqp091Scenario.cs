using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.OfficialClients;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

public sealed class OfficialAmqp091Scenario : IBatchPublishingScenario
{
    private const string QueueName = "benchmark-091-official";
    private const ushort Prefetch = 256;

    private IConnection? _connection;
    private IChannel? _channel;
    private string _consumerTag = string.Empty;

    public string Destination => QueueName;

    private IChannel Channel => _channel ?? throw new InvalidOperationException("The scenario is not open.");

    public Task OpenAsync(BrokerContainer broker)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return OpenAsync(broker.AmqpEndpoint);
    }

    public async Task OpenAsync(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        _connection = await OfficialAmqp091.ConnectAsync(endpoint);
        _channel = await OfficialAmqp091.CreateConfirmingChannelAsync(_connection);
        await _channel.QueueDeclareAsync(QueueName, durable: true, exclusive: false, autoDelete: false);
        await _channel.BasicQosAsync(0, Prefetch, global: false);
    }

    public Task ClearAsync() => Channel.QueuePurgeAsync(QueueName);

    public Task PublishAsync(
        int count,
        byte[] body)
    {
        var channel = Channel;
        return ConcurrentPublishing.RunAsync(count, () => channel.BasicPublishAsync(string.Empty, QueueName, body));
    }

    public Task PublishOneByOneAsync(
        int count,
        byte[] body)
    {
        var channel = Channel;
        return ConcurrentPublishing.PublishAsync(count, () => channel.BasicPublishAsync(string.Empty, QueueName, body));
    }

    /// <summary>Starts many publishes and waits for all of them, as the documentation of the client suggests.</summary>
    public Task PublishBatchesAsync(
        int count,
        byte[] body)
    {
        var channel = Channel;
        return BatchPublishing.RunAsync(
            count,
            () => BatchPublishing.PublishTogetherAsync(() => channel.BasicPublishAsync(string.Empty, QueueName, body)));
    }

    public async Task StartConsumerAsync(
        Countdown countdown,
        Action<ReadOnlyMemory<byte>>? inspect = null)
    {
        var channel = Channel;
        ArgumentNullException.ThrowIfNull(countdown);
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (
            _,
            delivery) =>
        {
            inspect?.Invoke(delivery.Body);
            await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false);
            countdown.Signal();
        };
        _consumerTag = await channel.BasicConsumeAsync(QueueName, autoAck: false, consumer);
    }

    public Task StopConsumingAsync() => Channel.BasicCancelAsync(_consumerTag);

    public async ValueTask DisposeAsync()
    {
        if (_channel is not null)
        {
            await _channel.QueueDeleteAsync(QueueName);
            await _channel.DisposeAsync();
        }

        if (_connection is not null)
        {
            await _connection.DisposeAsync();
        }
    }
}
