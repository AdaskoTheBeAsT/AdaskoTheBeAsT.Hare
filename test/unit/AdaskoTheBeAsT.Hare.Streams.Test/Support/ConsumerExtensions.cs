using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

internal static class ConsumerExtensions
{
    /// <summary>Closes the consumer after it handled this many chunks completely.</summary>
    public static async Task DisposeAfterAsync(
        this StreamConsumer consumer,
        BrokerConnection peer,
        int chunks)
    {
        await peer.WaitForAsync(StreamCommandKey.Credit, chunks);
        await consumer.DisposeAsync();
    }
}
