using System;

namespace AdaskoTheBeAsT.Hare.Core.Resilience;

/// <summary>Decides whether and when to connect again.</summary>
public interface IReconnectPolicy
{
    /// <summary>Decides about the next attempt.</summary>
    /// <param name="attempt">
    /// The number of failures in a row, starting at 1. A connection that opened and was lost soon counts too, but as the
    /// third failure at most.
    /// </param>
    /// <param name="error">The last failure.</param>
    /// <param name="delay">The time to wait before the next attempt.</param>
    /// <returns><see langword="false"/> to stop and report <paramref name="error"/>.</returns>
    bool ShouldRetry(
        int attempt,
        Exception error,
        out TimeSpan delay);
}
