using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Security;

public sealed class CredentialRefresherTest
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private readonly FakeTimeProvider _time = new();
    private readonly ScriptedCredentialsProvider _provider = new();
    private readonly ConcurrentQueue<string> _applied = new();

    [Fact]
    public async Task SecretWithoutExpiryNeedsNoRefreshAsync()
    {
        await Create().RunAsync(expiresAt: null, CancellationToken.None).WaitAsync(Timeout, TimeProvider.System);

        _provider.Requests.Should().Be(0);
    }

    [Theory]
    [InlineData(100)]
    [InlineData(100 * 24 * 3600)]
    public async Task RefreshesAfterFourFifthsOfTheLifetimeAsync(int lifetimeSeconds)
    {
        var lifetime = TimeSpan.FromSeconds(lifetimeSeconds);
        var run = Create().RunAsync(_time.GetUtcNow() + lifetime, CancellationToken.None);

        // Long waits consist of several timers, so the time moves in steps.
        for (var part = 0; part < 79; part++)
        {
            _time.Advance(lifetime / 100);
        }

        await Task.Delay(20);
        _provider.Requests.Should().Be(0);

        await AdvanceUntilAsync(run, lifetime / 100);
        _provider.Requests.Should().Be(1);
        _applied.Should().Equal("last");
    }

    [Fact]
    public async Task RefreshesAgainWhileTheNewSecretExpiresAsync()
    {
        _provider.Then(() => Task.FromResult(new HareCredentials("user", "second", _time.GetUtcNow().AddSeconds(100))));
        var run = Create().RunAsync(_time.GetUtcNow().AddSeconds(100), CancellationToken.None);

        await AdvanceUntilAsync(run, TimeSpan.FromSeconds(1));

        _applied.Should().Equal("second", "last");
    }

    [Fact]
    public async Task FailuresOfTheProviderAndTheBrokerAreTriedAgainBeforeTheExpiryAsync()
    {
        var expiry = _time.GetUtcNow().AddSeconds(100);
        _provider
            .Then(() => Task.FromException<HareCredentials>(new InvalidOperationException("no token server")))
            .Then(() => Task.FromResult(new HareCredentials("user", "refused")));
        var refresher = Create(credentials => string.Equals(credentials.Password, "refused", StringComparison.Ordinal)
            ? Task.FromException(new BrokerException("not accepted"))
            : Task.CompletedTask);
        var run = refresher.RunAsync(expiry, CancellationToken.None);

        await AdvanceUntilAsync(run, TimeSpan.FromSeconds(1));

        _applied.Should().Equal("refused", "last");
        _time.GetUtcNow().Should().BeBefore(expiry);
    }

    [Fact]
    public async Task ExpiredSecretDoesNotCauseABusyLoopAsync()
    {
        using var stop = new CancellationTokenSource();
        for (var step = 0; step < 100; step++)
        {
            _provider.Then(() =>
                Task.FromResult(new HareCredentials("user", "expired", _time.GetUtcNow().AddDays(-1))));
        }

        var run = Create().RunAsync(_time.GetUtcNow().AddDays(-1), stop.Token);
        await Task.Delay(20);
        _provider.Requests.Should().Be(0);

        _time.Advance(TimeSpan.FromSeconds(1));
        await Eventually.TrueAsync(() => _provider.Requests == 1, "the first refresh ran");
        await Task.Delay(20);
        _provider.Requests.Should().Be(1);

        await stop.CancelAsync();
        await run.WaitAsync(Timeout, TimeProvider.System);
    }

    [Fact]
    public async Task StopsWhileWaitingForTheTimeAsync()
    {
        using var stop = new CancellationTokenSource();
        var run = Create().RunAsync(_time.GetUtcNow().AddDays(1), stop.Token);

        await stop.CancelAsync();

        await run.WaitAsync(Timeout, TimeProvider.System);
        _provider.Requests.Should().Be(0);
    }

    [Fact]
    public async Task StopsAlthoughTheProviderHangsAsync()
    {
        using var stop = new CancellationTokenSource();
        _provider.Then(() => new TaskCompletionSource<HareCredentials>().Task);
        var run = Create().RunAsync(_time.GetUtcNow().AddSeconds(10), stop.Token);
        _time.Advance(TimeSpan.FromSeconds(8));
        await Eventually.TrueAsync(() => _provider.Requests == 1, "the provider was asked");

        await stop.CancelAsync();

        await run.WaitAsync(Timeout, TimeProvider.System);
        _applied.Should().BeEmpty();
    }

    private CredentialRefresher Create(Func<HareCredentials, Task>? apply = null) =>
        new(
            _provider,
            (
                credentials,
                _) =>
            {
                _applied.Enqueue(credentials.Password);
                return apply?.Invoke(credentials) ?? Task.CompletedTask;
            },
            _time,
            NullLogger.Instance);

    private async Task AdvanceUntilAsync(
        Task run,
        TimeSpan step)
    {
        for (var count = 0; count < 1000 && !run.IsCompleted; count++)
        {
            _time.Advance(step);

            // Gives the refresher time to start its next timer.
            await Task.Delay(2);
        }

        await run.WaitAsync(Timeout, TimeProvider.System);
    }
}
