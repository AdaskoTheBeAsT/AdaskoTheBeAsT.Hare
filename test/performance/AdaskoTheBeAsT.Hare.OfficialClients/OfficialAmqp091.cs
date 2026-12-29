using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using RabbitMQ.Client;

namespace AdaskoTheBeAsT.Hare.OfficialClients;

/// <summary>Connects with the official AMQP 0-9-1 client and its default settings.</summary>
public static class OfficialAmqp091
{
    public static Task<IConnection> ConnectAsync(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        var factory = new ConnectionFactory
        {
            HostName = endpoint.Host,
            Port = endpoint.Port,
            UserName = BrokerContainer.UserName,
            Password = BrokerContainer.Password,
        };
        return factory.CreateConnectionAsync();
    }

    /// <summary>Creates a channel on which a publish waits for the confirmation of the broker.</summary>
    public static Task<IChannel> CreateConfirmingChannelAsync(IConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return connection.CreateChannelAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true,
                outstandingPublisherConfirmationsRateLimiter: null));
    }
}
