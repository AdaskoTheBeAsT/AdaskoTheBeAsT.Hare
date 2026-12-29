using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

/// <summary>The same work, done by an official client or by Hare.</summary>
public interface IMessagingScenario : IAsyncDisposable
{
    /// <summary>Gets the name of the queue or stream.</summary>
    string Destination { get; }

    /// <summary>Connects and creates an empty queue or stream.</summary>
    Task OpenAsync(BrokerContainer broker);

    /// <summary>Connects through a proxy for the lifecycle and recovery checks.</summary>
    Task OpenAsync(HareEndpoint endpoint);

    /// <summary>Removes all messages, so that every measurement of publishing starts with the same broker state.</summary>
    Task ClearAsync();

    /// <summary>Publishes many messages at the same time and ends when the broker confirmed all of them.</summary>
    Task PublishAsync(
        int count,
        byte[] body);

    /// <summary>Publishes one message after the other and waits for the confirmation of each of them.</summary>
    Task PublishOneByOneAsync(
        int count,
        byte[] body);

    /// <summary>Starts a consumer and ends when it received and acknowledged <paramref name="count"/> messages.</summary>
    async Task ConsumeAsync(int count)
    {
        var countdown = new Countdown(count);
        await StartConsumerAsync(countdown);
        await countdown.Completion;
    }

    /// <summary>Returns when the consumer is subscribed. Only stability checks inspect the body.</summary>
    Task StartConsumerAsync(
        Countdown countdown,
        Action<ReadOnlyMemory<byte>>? inspect = null);

    /// <summary>Stops the consumer. Some clients need seconds for it, which would hide the speed of consuming.</summary>
    Task StopConsumingAsync();
}
