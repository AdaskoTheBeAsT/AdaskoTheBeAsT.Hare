using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Filling;

/// <summary>
/// Puts the messages for the consume benchmarks into a queue or stream. Both sides use the same filler, because the
/// publishing client decides how large the chunks of a stream are and which headers a message has.
/// </summary>
public interface IDestinationFiller
{
    /// <summary>Makes sure that exactly <paramref name="count"/> messages can be consumed.</summary>
    Task FillAsync(
        BrokerContainer broker,
        string destination,
        int count,
        byte[] body);
}
