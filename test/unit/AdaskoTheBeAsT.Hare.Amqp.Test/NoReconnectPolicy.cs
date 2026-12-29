using System;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>Never tries again.</summary>
internal sealed class NoReconnectPolicy : IReconnectPolicy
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
