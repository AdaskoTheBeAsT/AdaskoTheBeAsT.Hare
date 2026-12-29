using System;
using System.Buffers;
using System.Collections.Generic;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.OfficialClients;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

public sealed class OfficialStreamScenario
    : IBatchPublishingScenario,
        ISendLoopScenario,
        IEntryLoopScenario
{
    // The default is 2. This is the default of Hare, so that both consumers work with the same conditions.
    private const ushort InitialCredit = 10;

    private StreamSystem? _system;
    private Producer? _producer;
    private Consumer? _consumer;
    private Countdown _unconfirmed = new(0);

    public string Destination => "benchmark-stream-official";

    private StreamSystem Streams => _system ?? throw NotOpen();

    private Producer CurrentProducer => _producer ?? throw NotOpen();

    public Task OpenAsync(BrokerContainer broker)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return OpenAsync(broker.StreamEndpoint);
    }

    public async Task OpenAsync(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        _system = await OfficialStreams.ConnectAsync(endpoint);
        await RecreateAsync();
    }

    public async Task ClearAsync()
    {
        await CurrentProducer.Close();
        await Streams.DeleteStream(Destination);
        await RecreateAsync();
    }

    public Task PublishAsync(
        int count,
        byte[] body)
    {
        var producer = CurrentProducer;
        return ConcurrentPublishing.RunAsync(count, () => PublishOneAsync(producer, body));
    }

    public Task PublishOneByOneAsync(
        int count,
        byte[] body)
    {
        var producer = CurrentProducer;
        return ConcurrentPublishing.PublishAsync(count, () => PublishOneAsync(producer, body));
    }

    /// <summary>The client builds the batches, so this is the fastest way to use it.</summary>
    public Task PublishBatchesAsync(
        int count,
        byte[] body) =>
        PublishInOneLoopAsync(count, body);

    /// <summary>The client waits by itself when the limit is reached. A callback counts the confirmations.</summary>
    public async Task PublishInOneLoopAsync(
        int count,
        byte[] body)
    {
        var producer = CurrentProducer;
        var unconfirmed = new Countdown(count);
        _unconfirmed = unconfirmed;
        for (var i = 0; i < count; i++)
        {
            await producer.Send(new Message(body));
        }

        await unconfirmed.Completion;
    }

    /// <summary>Every entry has its own list, because the client keeps it until the confirmation.</summary>
    public async Task PublishEntriesInOneLoopAsync(
        int count,
        byte[] body)
    {
        var producer = CurrentProducer;
        var unconfirmed = new Countdown(count);
        _unconfirmed = unconfirmed;
        for (var sent = 0; sent < count; sent += IEntryLoopScenario.EntrySize)
        {
            var entry = new List<Message>(IEntryLoopScenario.EntrySize);
            for (var i = 0; i < IEntryLoopScenario.EntrySize; i++)
            {
                entry.Add(new Message(body));
            }

            await producer.Send(entry, CompressionType.None);
        }

        await unconfirmed.Completion;
    }

    public async Task StartConsumerAsync(
        Countdown countdown,
        Action<ReadOnlyMemory<byte>>? inspect = null)
    {
        ArgumentNullException.ThrowIfNull(countdown);
        _consumer = await Consumer.Create(
            new ConsumerConfig(Streams, Destination)
            {
                OffsetSpec = default(OffsetTypeFirst),
                InitialCredits = InitialCredit,
                MessageHandler = (
                    _,
                    _,
                    _,
                    message) =>
                {
                    if (inspect is not null)
                    {
                        var body = message.Data.Contents;
                        inspect(body.IsSingleSegment ? body.First : body.ToArray());
                    }

                    countdown.Signal();
                    return Task.CompletedTask;
                },
            });
    }

    public async Task StopConsumingAsync()
    {
        if (_consumer is not null)
        {
            await _consumer.Close();
            _consumer = null;
        }
    }

    public async ValueTask DisposeAsync()
    {
        await StopConsumingAsync();
        if (_producer is not null)
        {
            await _producer.Close();
        }

        if (_system is not null)
        {
            await _system.DeleteStream(Destination);
            await _system.Close();
        }
    }

    private static InvalidOperationException NotOpen() => new("The scenario is not open.");

    private static async ValueTask PublishOneAsync(
        Producer producer,
        byte[] body)
    {
        var message = new TrackedMessage(body);
        await producer.Send(message);
        await message.Confirmation;
    }

    private async Task RecreateAsync()
    {
        await Streams.CreateStream(new StreamSpec(Destination));
        _producer = await Producer.Create(
            new ProducerConfig(Streams, Destination)
            {
                ConfirmationHandler = OnConfirmationAsync,
                MaxInFlight = ISendLoopScenario.MaxUnconfirmed,
            });
    }

    private Task OnConfirmationAsync(MessagesConfirmation confirmation)
    {
        if (confirmation.Messages is [TrackedMessage, ..])
        {
            foreach (var message in confirmation.Messages)
            {
                ((TrackedMessage)message).Complete(confirmation.Status);
            }
        }
        else
        {
            _unconfirmed.Signal(confirmation);
        }

        return Task.CompletedTask;
    }
}
