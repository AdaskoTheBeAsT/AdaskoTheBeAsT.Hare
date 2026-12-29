using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

/// <summary>
/// A client that builds batches by itself. One loop sends message after message, and at most
/// <see cref="MaxUnconfirmed"/> of them wait for the broker.
/// </summary>
public interface ISendLoopScenario : IMessagingScenario
{
    /// <summary>The default of the official stream client. All stream producers use it.</summary>
    public const int MaxUnconfirmed = 1000;

    /// <summary>Finishes when the broker has confirmed every message.</summary>
    Task PublishInOneLoopAsync(
        int count,
        byte[] body);
}
