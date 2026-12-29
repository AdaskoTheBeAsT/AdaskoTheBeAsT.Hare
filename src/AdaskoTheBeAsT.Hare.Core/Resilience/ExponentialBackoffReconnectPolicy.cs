using System;

namespace AdaskoTheBeAsT.Hare.Core.Resilience;

/// <summary>
/// Waits a random time between zero and a limit that doubles with every failure. It stops at once for errors that
/// repeating cannot fix.
/// </summary>
public sealed class ExponentialBackoffReconnectPolicy : IReconnectPolicy
{
    private readonly TimeSpan _baseDelay;
    private readonly TimeSpan _maxDelay;
    private readonly int _maxAttempts;
    private readonly Func<double> _random;

    public ExponentialBackoffReconnectPolicy()
        : this(TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(30), int.MaxValue)
    {
    }

    /// <summary>Creates a policy with its own limits.</summary>
    /// <param name="baseDelay">The limit after the first failure.</param>
    /// <param name="maxDelay">The largest limit.</param>
    /// <param name="maxAttempts">The number of failures in a row after which to stop.</param>
    public ExponentialBackoffReconnectPolicy(
        TimeSpan baseDelay,
        TimeSpan maxDelay,
        int maxAttempts)
        : this(baseDelay, maxDelay, maxAttempts, Random.Shared.NextDouble)
    {
    }

    internal ExponentialBackoffReconnectPolicy(
        TimeSpan baseDelay,
        TimeSpan maxDelay,
        int maxAttempts,
        Func<double> random)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(baseDelay, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxDelay, baseDelay);
        ArgumentOutOfRangeException.ThrowIfNegative(maxAttempts);
        _baseDelay = baseDelay;
        _maxDelay = maxDelay;
        _maxAttempts = maxAttempts;
        _random = random;
    }

    public bool ShouldRetry(
        int attempt,
        Exception error,
        out TimeSpan delay)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(attempt);
        ArgumentNullException.ThrowIfNull(error);
        if (attempt > _maxAttempts
            || IsPermanent(error))
        {
            delay = TimeSpan.Zero;
            return false;
        }

        var limit = Math.Min(
            _baseDelay.TotalMilliseconds * Math.Pow(2, Math.Min(attempt - 1, 30)),
            _maxDelay.TotalMilliseconds);

        // The floor of one millisecond keeps a lucky random value from turning retries into a busy loop.
        delay = TimeSpan.FromMilliseconds(Math.Max(1, limit * _random()));
        return true;
    }

    private static bool IsPermanent(Exception error) =>
        error is AuthenticationFailedException or HareProtocolException or BrokerException { IsTransient: false };
}
