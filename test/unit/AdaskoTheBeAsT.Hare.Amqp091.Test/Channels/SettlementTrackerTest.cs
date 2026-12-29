using System;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Core;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Channels;

public sealed class SettlementTrackerTest
{
    [Fact]
    public void SettlesEachDeliveryOnce()
    {
        var tracker = Track(1, 2, 3);

        tracker.Settle(2, multiple: false);

        tracker.IsOutstanding(2).Should().BeFalse();
        tracker.TrySettle(2).Should().BeFalse();
        tracker.Invoking(t => t.Settle(2, multiple: false)).Should().Throw<InvalidOperationException>();
        tracker.Invoking(t => t.Settle(2, multiple: true)).Should().Throw<InvalidOperationException>();
        tracker.Invoking(t => t.Settle(0, multiple: false)).Should().Throw<InvalidOperationException>();
        tracker.Count.Should().Be(2);
    }

    [Fact]
    public void SettlesManyAtOnce()
    {
        var tracker = Track(1, 2, 3, 4, 5);

        tracker.Settle(3, multiple: true);
        tracker.Count.Should().Be(2);
        tracker.IsOutstanding(4).Should().BeTrue();

        tracker.Settle(0, multiple: true);
        tracker.Count.Should().Be(0);
    }

    [Fact]
    public void RefusesANumberThatIsStillInUse() =>
        Track(1).Invoking(tracker => tracker.Track(1)).Should().Throw<HareProtocolException>();

    [Fact]
    public void ARollbackUndoesOnlyTheOpenTransaction()
    {
        var tracker = Track(1, 2, 3, 4);
        tracker.Settle(1, multiple: false);
        tracker.BeginTransaction();
        tracker.Settle(2, multiple: false);
        tracker.CommitTransaction();
        tracker.Settle(4, multiple: true);

        tracker.RollbackTransaction();
        tracker.RollbackTransaction();

        tracker.Count.Should().Be(2);
        tracker.IsOutstanding(3).Should().BeTrue();
        tracker.IsOutstanding(4).Should().BeTrue();
    }

    [Fact]
    public void ForgetsEverythingWhenTheBrokerDeliversAgain()
    {
        var tracker = Track(1, 2);

        tracker.BeginRecovery();
        tracker.BeginRecovery();
        tracker.EndRecovery();

        tracker.Count.Should().Be(0);
        tracker.IsRecovering.Should().BeTrue();
        tracker.EndRecovery();
        tracker.IsRecovering.Should().BeFalse();
    }

    private static SettlementTracker Track(params ulong[] deliveryTags)
    {
        var tracker = new SettlementTracker();
        foreach (var deliveryTag in deliveryTags)
        {
            tracker.Track(deliveryTag);
        }

        return tracker;
    }
}
