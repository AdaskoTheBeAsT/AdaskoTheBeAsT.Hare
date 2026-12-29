using System;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Resilience;

public sealed class ExponentialBackoffReconnectPolicyTest
{
    [Theory]
    [InlineData(1, 100)]
    [InlineData(2, 200)]
    [InlineData(4, 800)]
    [InlineData(5, 1000)]
    [InlineData(1_000_000, 1000)]
    public void LimitDoublesUpToTheMaximum(
        int attempt,
        int expectedMilliseconds)
    {
        var policy = new ExponentialBackoffReconnectPolicy(
            TimeSpan.FromMilliseconds(100),
            TimeSpan.FromSeconds(1),
            int.MaxValue,
            () => 1.0);

        policy.ShouldRetry(attempt, new ConnectionClosedException(), out var delay).Should().BeTrue();

        delay.Should().Be(TimeSpan.FromMilliseconds(expectedMilliseconds));
    }

    [Fact]
    public void DelayIsNeverZero()
    {
        var policy = new ExponentialBackoffReconnectPolicy(
            TimeSpan.FromMilliseconds(100),
            TimeSpan.FromSeconds(1),
            int.MaxValue,
            () => 0.0);

        policy.ShouldRetry(1, new ConnectionClosedException(), out var delay).Should().BeTrue();

        delay.Should().BeGreaterThan(TimeSpan.Zero);
    }

    [Fact]
    public void StopsForPermanentErrorsAndAfterTheLimit()
    {
        var policy = new ExponentialBackoffReconnectPolicy(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1), 2);

        policy.ShouldRetry(1, new AuthenticationFailedException(), out _).Should().BeFalse();
        policy.ShouldRetry(1, new HareProtocolException(), out _).Should().BeFalse();
        policy.ShouldRetry(1, new BrokerException("no"), out _).Should().BeFalse();
        policy.ShouldRetry(
                1,
                new BrokerException("busy")
                {
                    IsTransient = true,
                },
                out _)
            .Should()
            .BeTrue();
        policy.ShouldRetry(2, new TimeoutException(), out _).Should().BeTrue();
        policy.ShouldRetry(3, new TimeoutException(), out _).Should().BeFalse();
    }
}
