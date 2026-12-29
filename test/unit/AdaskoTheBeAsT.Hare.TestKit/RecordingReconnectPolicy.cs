using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.TestKit;

/// <summary>Always tries again after a moment and remembers how many failures in a row it was told.</summary>
public sealed class RecordingReconnectPolicy : IReconnectPolicy
{
    private readonly ConcurrentQueue<int> _attempts = new();

    public IReadOnlyCollection<int> Attempts => _attempts;

    public bool ShouldRetry(
        int attempt,
        Exception error,
        out TimeSpan delay)
    {
        _attempts.Enqueue(attempt);
        delay = TimeSpan.FromMilliseconds(1);
        return true;
    }
}
