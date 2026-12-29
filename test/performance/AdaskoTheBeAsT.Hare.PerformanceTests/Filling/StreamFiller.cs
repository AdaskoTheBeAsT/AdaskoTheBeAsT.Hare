using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.OfficialClients;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Filling;

/// <summary>Publishes with the official stream client. Consuming removes nothing, so it fills a stream only once.</summary>
public sealed class StreamFiller : IDestinationFiller
{
    private bool _isFilled;

    public async Task FillAsync(
        BrokerContainer broker,
        string destination,
        int count,
        byte[] body)
    {
        ArgumentNullException.ThrowIfNull(broker);
        if (_isFilled)
        {
            return;
        }

        var streams = await OfficialStreams.ConnectAsync(broker.StreamEndpoint);
        var unconfirmed = new Countdown(count);
        var producer = await Producer.Create(
            new ProducerConfig(streams, destination)
            {
                ConfirmationHandler = confirmation =>
                {
                    unconfirmed.Signal(confirmation);
                    return Task.CompletedTask;
                },
            });
        for (var i = 0; i < count; i++)
        {
            await producer.Send(new Message(body));
        }

        await unconfirmed.Completion;
        await producer.Close();
        await streams.Close();
        _isFilled = true;
    }
}
