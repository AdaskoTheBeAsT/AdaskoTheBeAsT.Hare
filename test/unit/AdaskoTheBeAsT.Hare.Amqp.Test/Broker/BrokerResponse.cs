using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Broker;

/// <summary>The answer to a management request.</summary>
internal sealed record BrokerResponse(
    int Status,
    AmqpValue Body = default)
{
    public static BrokerResponse CreateQueueInfo(
        string queue,
        int status = 200) =>
        new(
            status,
            new AmqpMap
            {
                ["name"] = queue,
                ["durable"] = true,
                ["auto_delete"] = false,
                ["exclusive"] = false,
                ["type"] = "classic",
                ["arguments"] = new AmqpMap(),
                ["leader"] = "rabbit@fake",
                ["replicas"] = AmqpValue.FromArray("rabbit@fake"),
                ["message_count"] = 3UL,
                ["consumer_count"] = 1u,
            });
}
