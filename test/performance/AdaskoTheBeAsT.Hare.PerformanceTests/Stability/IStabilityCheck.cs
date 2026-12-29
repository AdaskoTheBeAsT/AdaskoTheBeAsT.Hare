using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>Something that happens to an open client with a running consumer.</summary>
internal interface IStabilityCheck
{
    string Name { get; }

    int MessageCount { get; }

    /// <summary>Gets a value indicating whether a message may arrive more than once.</summary>
    bool AllowsDuplicates { get; }

    /// <summary>Finishes when all messages arrived. A failure throws.</summary>
    Task RunAsync(CheckContext context);
}
