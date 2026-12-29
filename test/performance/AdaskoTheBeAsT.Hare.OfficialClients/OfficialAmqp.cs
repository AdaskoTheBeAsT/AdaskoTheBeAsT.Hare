using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using RabbitMQ.AMQP.Client;
using RabbitMQ.AMQP.Client.Impl;

namespace AdaskoTheBeAsT.Hare.OfficialClients;

/// <summary>Connects with the official AMQP 1.0 client and its default settings.</summary>
public static class OfficialAmqp
{
    public static IEnvironment CreateEnvironment(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return AmqpEnvironment.Create(
            ConnectionSettingsBuilder.Create()
                .Host(endpoint.Host)
                .Port(endpoint.Port)
                .User(BrokerContainer.UserName)
                .Password(BrokerContainer.Password)
                .Build());
    }

    /// <summary>Publishes a message and throws when the broker did not accept it.</summary>
    public static async ValueTask PublishAsync(
        IPublisher publisher,
        byte[] body)
    {
        ArgumentNullException.ThrowIfNull(publisher);

        // RabbitMQ reports Hare's body-only publish as transient. This client defaults to persistent.
        var result = await publisher.PublishAsync(new AmqpMessage(body).Durable(durable: false));
        if (result.Outcome.State != OutcomeState.Accepted)
        {
            throw new InvalidOperationException($"The broker answered {result.Outcome.State}.");
        }
    }
}
