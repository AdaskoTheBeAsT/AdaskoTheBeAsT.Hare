using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

/// <summary>
/// A stream client that stores many messages as one entry (a sub-entry batch). The broker writes, confirms and delivers
/// the entry like a single message, so it has much less work.
/// </summary>
public interface IEntryLoopScenario : IMessagingScenario
{
    /// <summary>The number of messages in one entry.</summary>
    public const int EntrySize = 100;

    /// <summary>
    /// Sends <paramref name="count"/> messages in entries without compression. At most
    /// <see cref="ISendLoopScenario.MaxUnconfirmed"/> entries wait for the broker. Finishes when all are confirmed.
    /// </summary>
    Task PublishEntriesInOneLoopAsync(
        int count,
        byte[] body);
}
