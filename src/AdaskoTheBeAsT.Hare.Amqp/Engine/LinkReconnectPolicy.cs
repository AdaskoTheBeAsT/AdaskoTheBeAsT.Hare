using System;
using System.Threading;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>
/// The configured policy for attaching a link again. When the client gave up connecting, the link gives up too instead
/// of starting the same attempts again.
/// </summary>
internal sealed class LinkReconnectPolicy : IReconnectPolicy
{
    private readonly IReconnectPolicy _policy;
    private Exception? _final;

    public LinkReconnectPolicy(IReconnectPolicy policy)
    {
        _policy = policy;
    }

    public void StopOn(Exception error) => Volatile.Write(ref _final, error);

    public bool ShouldRetry(
        int attempt,
        Exception error,
        out TimeSpan delay)
    {
        if (ReferenceEquals(error, Volatile.Read(ref _final)))
        {
            delay = TimeSpan.Zero;
            return false;
        }

        return _policy.ShouldRetry(attempt, error, out delay);
    }
}
