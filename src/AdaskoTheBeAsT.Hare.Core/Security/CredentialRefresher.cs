using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>Replaces the credentials of an open connection before they expire.</summary>
public sealed class CredentialRefresher
{
    /// <summary>The part of the lifetime that passes before the refresh. The rest is left for retries.</summary>
    private const double UsedLifetime = 0.8;

    private static readonly TimeSpan ShortestDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan LongestRetryDelay = TimeSpan.FromSeconds(30);

    // Timers cannot wait longer than about 49 days, so long waits are split.
    private static readonly TimeSpan LongestWait = TimeSpan.FromDays(30);

    private readonly ICredentialsProvider _provider;
    private readonly Func<HareCredentials, CancellationToken, Task> _apply;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;

    /// <summary>Creates a refresher that is not running yet.</summary>
    /// <param name="provider">The source of new credentials.</param>
    /// <param name="apply">Sends the new credentials to the broker and completes when the broker accepted them.</param>
    /// <param name="timeProvider">The clock.</param>
    /// <param name="logger">Receives failed attempts.</param>
    public CredentialRefresher(
        ICredentialsProvider provider,
        Func<HareCredentials, CancellationToken, Task> apply,
        TimeProvider timeProvider,
        ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(provider);
        ArgumentNullException.ThrowIfNull(apply);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);
        _provider = provider;
        _apply = apply;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <summary>
    /// Runs until the credentials have no expiry or the token is canceled. The task never fails, and it does not wait
    /// for a provider that ignores the token.
    /// </summary>
    public async Task RunAsync(
        DateTimeOffset? expiresAt,
        CancellationToken stopToken)
    {
        while (expiresAt is { } expiry)
        {
            var refreshAt = _timeProvider.GetUtcNow()
                            + Max((expiry - _timeProvider.GetUtcNow()) * UsedLifetime, ShortestDelay);
            if (!await WaitUntilAsync(refreshAt, stopToken).ConfigureAwait(false))
            {
                return;
            }

            expiresAt = await RefreshAsync(expiry, stopToken).ConfigureAwait(false);
        }
    }

    private static TimeSpan Max(
        TimeSpan left,
        TimeSpan right) =>
        left > right ? left : right;

    private static TimeSpan Min(
        TimeSpan left,
        TimeSpan right) =>
        left < right ? left : right;

    /// <summary>Tries until one attempt works. Returns the expiry of the new credentials.</summary>
    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification =
            "The connection works until the old secret expires, so every failure is logged and tried again.")]
    private async Task<DateTimeOffset?> RefreshAsync(
        DateTimeOffset expiry,
        CancellationToken stopToken)
    {
        while (!stopToken.IsCancellationRequested)
        {
            TimeSpan delay;
            try
            {
                var credentials = await _provider.WaitForCredentialsAsync(stopToken).ConfigureAwait(false);

                await _apply(credentials, stopToken).ConfigureAwait(false);
                CredentialRefreshLog.Refreshed(_logger);
                return credentials.ExpiresAt;
            }
            catch (Exception exception)
            {
                if (stopToken.IsCancellationRequested)
                {
                    return null;
                }

                delay = Max(Min((expiry - _timeProvider.GetUtcNow()) / 4, LongestRetryDelay), ShortestDelay);
                CredentialRefreshLog.Failed(_logger, delay, exception);
            }

            await WaitUntilAsync(_timeProvider.GetUtcNow() + delay, stopToken).ConfigureAwait(false);
        }

        return null;
    }

    /// <summary>Returns <see langword="false"/> when the token was canceled first.</summary>
    private async Task<bool> WaitUntilAsync(
        DateTimeOffset time,
        CancellationToken stopToken)
    {
        while (!stopToken.IsCancellationRequested)
        {
            var remaining = time - _timeProvider.GetUtcNow();
            if (remaining <= TimeSpan.Zero)
            {
                return true;
            }

            await Task.Delay(Min(remaining, LongestWait), _timeProvider, stopToken)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        return false;
    }
}
