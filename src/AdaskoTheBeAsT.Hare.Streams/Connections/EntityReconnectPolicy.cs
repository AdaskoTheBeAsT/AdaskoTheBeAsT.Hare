using System;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Tells a producer or a consumer when the configured policy gives up, because that is its end.</summary>
internal sealed class EntityReconnectPolicy : IReconnectPolicy
{
    private readonly IReconnectPolicy _policy;
    private readonly Action<Exception> _onGivenUp;

    public EntityReconnectPolicy(
        IReconnectPolicy policy,
        Action<Exception> onGivenUp)
    {
        _policy = policy;
        _onGivenUp = onGivenUp;
    }

    public bool ShouldRetry(
        int attempt,
        Exception error,
        out TimeSpan delay)
    {
        if (_policy.ShouldRetry(attempt, error, out delay))
        {
            return true;
        }

        _onGivenUp(error);
        return false;
    }
}
