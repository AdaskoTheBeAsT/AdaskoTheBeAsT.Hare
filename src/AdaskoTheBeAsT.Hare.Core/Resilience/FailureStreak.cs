using System;

namespace AdaskoTheBeAsT.Hare.Core.Resilience;

/// <summary>Counts the failures in a row for an <see cref="IReconnectPolicy"/>. It is not thread-safe.</summary>
public sealed class FailureStreak
{
    /// <summary>
    /// The most that connections which opened, but did not last, can count. The broker answers, so waiting ever longer
    /// would not help it. The rest of the delay keeps a client that is thrown out at once from reconnecting in a loop.
    /// </summary>
    private const int MaxEarlyLosses = 3;

    private static readonly TimeSpan StableAfter = TimeSpan.FromSeconds(10);

    public int Count { get; private set; }

    /// <summary>Counts an attempt that did not lead to a connection.</summary>
    public void AddFailure() => Count++;

    /// <summary>Counts the loss of something that had been opened. It starts over when that lived long enough.</summary>
    public void AddLoss(TimeSpan lifetime) => Count = lifetime >= StableAfter ? 1 : Math.Min(Count + 1, MaxEarlyLosses);
}
