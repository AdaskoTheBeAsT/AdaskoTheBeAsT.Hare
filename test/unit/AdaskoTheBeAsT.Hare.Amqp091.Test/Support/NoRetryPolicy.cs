using System;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>Reports the first failure to the caller.</summary>
internal sealed class NoRetryPolicy : IReconnectPolicy
{
    public bool ShouldRetry(
        int attempt,
        Exception error,
        out TimeSpan delay)
    {
        delay = TimeSpan.Zero;
        return false;
    }
}
