using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.OfficialClients;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Filling;

/// <summary>Publishes with the official AMQP 1.0 client.</summary>
public sealed class AmqpQueueFiller : IDestinationFiller
{
    public async Task FillAsync(
        BrokerContainer broker,
        string destination,
        int count,
        byte[] body)
    {
        ArgumentNullException.ThrowIfNull(broker);
        var environment = OfficialAmqp.CreateEnvironment(broker.AmqpEndpoint);
        using var connection = await environment.CreateConnectionAsync();
        await connection.Management().Queue(destination).PurgeAsync();
        using var publisher = await connection.PublisherBuilder().Queue(destination).BuildAsync();
        if (count == 1)
        {
            await OfficialAmqp.PublishAsync(publisher, body);
        }
        else
        {
            await ConcurrentPublishing.RunAsync(count, () => OfficialAmqp.PublishAsync(publisher, body));
        }

        await publisher.CloseAsync();
        await environment.CloseAsync();
    }
}
