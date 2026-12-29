using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.Streams;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

public sealed class HareStreamScenario
    : IBatchPublishingScenario,
        ISendLoopScenario,
        IEntryLoopScenario
{
    private const string StreamName = "benchmark-stream-hare";

    private StreamClient? _client;
    private StreamProducer? _producer;
    private StreamConsumer? _consumer;

    public string Destination => StreamName;

    private StreamClient Client => _client ?? throw NotOpen();

    private StreamProducer Producer => _producer ?? throw NotOpen();

    public Task OpenAsync(BrokerContainer broker)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return OpenAsync(broker.StreamEndpoint);
    }

    public async Task OpenAsync(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        _client = new StreamClient(
            new StreamClientOptions
            {
                Endpoints = [endpoint],
                AddressResolver = new FixedAddressResolver(endpoint),
                Credentials = new StaticCredentialsProvider(BrokerContainer.UserName, BrokerContainer.Password),
            });
        await RecreateAsync();
    }

    public async Task ClearAsync()
    {
        await Producer.DisposeAsync();
        await Client.Topology.DeleteStreamAsync(StreamName);
        await RecreateAsync();
    }

    public Task PublishAsync(
        int count,
        byte[] body)
    {
        var producer = Producer;
        return ConcurrentPublishing.RunAsync(count, () => producer.PublishAsync(body));
    }

    public Task PublishOneByOneAsync(
        int count,
        byte[] body)
    {
        var producer = Producer;
        return ConcurrentPublishing.PublishAsync(count, () => producer.PublishAsync(body));
    }

    public Task PublishBatchesAsync(
        int count,
        byte[] body)
    {
        var producer = Producer;
        var batch = Repeat(body, BatchPublishing.BatchSize);
        return BatchPublishing.RunAsync(count, () => producer.PublishBatchAsync(batch));
    }

    public Task PublishInOneLoopAsync(
        int count,
        byte[] body)
    {
        var producer = Producer;
        return RunLoopAsync(count, () => producer.PublishAsync(body));
    }

    /// <summary>All entries share the list of bodies. The client allows it, because it only reads the list.</summary>
    public Task PublishEntriesInOneLoopAsync(
        int count,
        byte[] body)
    {
        var producer = Producer;
        var entry = Repeat(body, IEntryLoopScenario.EntrySize);
        return RunLoopAsync(
            count / IEntryLoopScenario.EntrySize,
            () => producer.PublishCompressedBatchAsync(entry, StreamCompression.None));
    }

    public async Task StartConsumerAsync(
        Countdown countdown,
        Action<ReadOnlyMemory<byte>>? inspect = null)
    {
        ArgumentNullException.ThrowIfNull(countdown);
        _consumer = await Client.ConsumeAsync(
            new StreamConsumerOptions(StreamName)
            {
                Offset = StreamOffset.First,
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
        if (_producer is not null)
        {
            await _producer.DisposeAsync();
        }

        if (_client is not null)
        {
            await _client.Topology.DeleteStreamAsync(StreamName);
            await _client.DisposeAsync();
        }
    }

    private static InvalidOperationException NotOpen() => new("The scenario is not open.");

    private static ReadOnlyMemory<byte>[] Repeat(
        byte[] body,
        int count) =>
        [.. Enumerable.Repeat(new ReadOnlyMemory<byte>(body), count)];

    /// <summary>Waits for the oldest confirmation when the limit is reached.</summary>
    private static async Task RunLoopAsync(
        int count,
        Func<ValueTask> publish)
    {
        var unconfirmed = new ValueTask[ISendLoopScenario.MaxUnconfirmed];
        for (var i = 0; i < count; i++)
        {
            var place = i % unconfirmed.Length;
            await unconfirmed[place];
            unconfirmed[place] = publish();
        }

        foreach (var confirmation in unconfirmed)
        {
            await confirmation;
        }
    }

    private async Task RecreateAsync()
    {
        await Client.Topology.CreateStreamAsync(new StreamDefinition(StreamName));
        _producer = await Client.CreateProducerAsync(
            new StreamProducerOptions(StreamName)
            {
                MaxUnconfirmed = ISendLoopScenario.MaxUnconfirmed,
            });
    }
}
