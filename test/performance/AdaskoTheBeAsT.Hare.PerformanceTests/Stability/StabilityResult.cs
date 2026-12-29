namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>The outcome of one check. Every client is measured in its own process.</summary>
/// <param name="Client">The scenario type.</param>
/// <param name="Check">The name of the check.</param>
/// <param name="Cycle">The number of the check in this process, starting at 1.</param>
/// <param name="Expected">How many different messages were published.</param>
/// <param name="AllConfirmed">Whether the client confirmed all of them, or null when another client published.</param>
/// <param name="FailedPublishes">How many publishes failed or took too long and were repeated.</param>
/// <param name="Missing">How many messages never arrived.</param>
/// <param name="Duplicates">How many messages arrived again.</param>
/// <param name="AllowsDuplicates">Whether duplicates are correct, because messages were repeated.</param>
/// <param name="Invalid">How many bodies were changed.</param>
/// <param name="OpenConnections">How many connections were left after the client was closed.</param>
/// <param name="ElapsedMs">The time of the whole check.</param>
/// <param name="RecoveryMs">The time from the end of the fault until a new message arrived.</param>
/// <param name="CloseMs">The time to close the client.</param>
/// <param name="HeapBytes">The managed memory that is still in use after the client was closed.</param>
/// <param name="Error">What went wrong.</param>
internal sealed record StabilityResult(
    string Client,
    string Check,
    int Cycle,
    int Expected,
    bool? AllConfirmed,
    int? FailedPublishes,
    int Missing,
    int Duplicates,
    bool AllowsDuplicates,
    int Invalid,
    int OpenConnections,
    double ElapsedMs,
    double? RecoveryMs,
    double? CloseMs,
    long HeapBytes,
    string? Error)
{
    public bool Passed =>
        Error is null
        && AllConfirmed is not false
        && Missing == 0
        && (Duplicates == 0 || AllowsDuplicates)
        && Invalid == 0
        && OpenConnections == 0;
}
