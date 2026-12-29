using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

/// <summary>A client that can publish many messages with one call and wait once for all confirmations.</summary>
public interface IBatchPublishingScenario : IMessagingScenario
{
    Task PublishBatchesAsync(
        int count,
        byte[] body);
}
