using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.OfficialClients;
using RabbitMQ.Client;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Filling;

/// <summary>Publishes without confirm tracking, because the tracking adds a header to every message.</summary>
public sealed class Amqp091QueueFiller : IDestinationFiller
{
    public async Task FillAsync(
        BrokerContainer broker,
        string destination,
        int count,
        byte[] body)
    {
        ArgumentNullException.ThrowIfNull(broker);
        await using var connection = await OfficialAmqp091.ConnectAsync(broker.AmqpEndpoint);
        await using var channel = await connection.CreateChannelAsync();
        await channel.QueuePurgeAsync(destination);
        for (var i = 0; i < count; i++)
        {
            await channel.BasicPublishAsync(string.Empty, destination, body);
        }

        // The broker answers after it handled the messages of the same channel. A consumer may have taken them by then.
        var queue = await channel.QueueDeclarePassiveAsync(destination);
        while (queue.MessageCount < count
               && queue.ConsumerCount == 0)
        {
            await Task.Delay(10);
            queue = await channel.QueueDeclarePassiveAsync(destination);
        }
    }
}
