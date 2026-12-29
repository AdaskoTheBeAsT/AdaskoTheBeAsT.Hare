using System;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Resilience;

public sealed class FailureStreakTest
{
    private readonly FailureStreak _streak = new();

    [Fact]
    public void FailuresAddUp()
    {
        for (var i = 1; i <= 20; i++)
        {
            _streak.AddFailure();
            _streak.Count.Should().Be(i);
        }
    }

    [Fact]
    public void EarlyLossesCountAsTheThirdFailureAtMost()
    {
        int[] expected = [1, 2, 3, 3, 3];
        foreach (var count in expected)
        {
            _streak.AddLoss(TimeSpan.FromMilliseconds(50));
            _streak.Count.Should().Be(count);
        }
    }

    [Fact]
    public void AnOpenedConnectionShortensALongStreak()
    {
        for (var i = 0; i < 20; i++)
        {
            _streak.AddFailure();
        }

        _streak.AddLoss(TimeSpan.FromSeconds(9));
        _streak.Count.Should().Be(3);

        _streak.AddFailure();
        _streak.Count.Should().Be(4);
    }

    [Fact]
    public void AStableConnectionStartsOver()
    {
        for (var i = 0; i < 20; i++)
        {
            _streak.AddFailure();
        }

        _streak.AddLoss(TimeSpan.FromSeconds(10));

        _streak.Count.Should().Be(1);
    }
}
