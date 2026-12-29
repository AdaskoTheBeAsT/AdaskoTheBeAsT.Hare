using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>Verifies AMQP 1.0 local transactions (coordinator declare/discharge, transactional publish and retirement).</summary>
public sealed class TransactionTest
{
    private const int TestTimeout = 10_000;

    [Fact(Timeout = TestTimeout)]
    public async Task DeclarePublishAndCommitFollowsAmqpTransactionProtocolAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("orders"),
            },
            ct);

        await using var tx = await client.BeginTransactionAsync(ct);
        tx.Id.IsEmpty.Should().BeFalse();
        tx.IsCompleted.Should().BeFalse();
        var expectedTxId = tx.Id.ToArray();

        await tx.PublishAsync(publisher, "one"u8.ToArray(), ct);
        await publisher.PublishAsync(
            new AmqpMessage("two"u8.ToArray())
            {
                Properties = new AmqpProperties
                {
                    Subject = "s",
                },
            },
            tx,
            ct);
        await tx.PublishBatchAsync(publisher, ["three"u8.ToArray(), "four"u8.ToArray()], ct);
        await tx.CommitAsync(ct);

        tx.IsCompleted.Should().BeTrue();

        var coordinatorAttach = broker.Connection.GetFrames(PerformativeCode.Attach)
            .Single(f => f[6].AsDescribed().Descriptor.AsUInt64() == PerformativeCode.Coordinator);
        coordinatorAttach[6].AsDescribed().Value.AsList()[0]
            .AsList()
            .Select(v => v.AsString())
            .Should()
            .Equal("amqp:local-transactions");

        var published = broker.Connection.Messages.Where(m => !m.Link.IsCoordinator).ToArray();
        published.Should().HaveCount(4);
        published.Should().OnlyContain(m => m.TransactionId != null && m.TransactionId.SequenceEqual(expectedTxId));

        var coordinatorMessages = broker.Connection.Messages.Where(m => m.Link.IsCoordinator).ToArray();
        coordinatorMessages.Should().HaveCount(2);
        AmqpMessageView.Parse(coordinatorMessages[0].Encoded)
            .ValueBody.AsDescribed()
            .Descriptor.AsUInt64()
            .Should()
            .Be(PerformativeCode.Declare);
        var discharge = AmqpMessageView.Parse(coordinatorMessages[1].Encoded).ValueBody.AsDescribed();
        discharge.Descriptor.AsUInt64().Should().Be(PerformativeCode.Discharge);
        discharge.Value.AsList()[0].AsBinary().Span.SequenceEqual(expectedTxId).Should().BeTrue();
        discharge.Value.AsList()[1].AsBoolean().Should().BeFalse("commit sends fail=false");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RollbackAndDisposeOfUncommittedTransactionSendDischargeFailTrueAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        await using var client = broker.CreateClient();

        var tx1 = await client.BeginTransactionAsync(ct);
        await tx1.RollbackAsync(ct);
        tx1.IsCompleted.Should().BeTrue();

        await using (var tx2 = await client.BeginTransactionAsync(ct))
        {
            tx2.IsCompleted.Should().BeFalse();
        }

        var discharges = broker.Connection.Messages
            .Where(m => m.Link.IsCoordinator)
            .Select(m => AmqpMessageView.Parse(m.Encoded).ValueBody.AsDescribed())
            .Where(d => d.Descriptor.AsUInt64() == PerformativeCode.Discharge)
            .ToArray();

        discharges.Should().HaveCount(2);
        discharges.Should().OnlyContain(d => d.Value.AsList()[1].AsBoolean());
    }

    [Fact(Timeout = TestTimeout)]
    public async Task TransactionalDeliveryRetirementSendsUnsettledTransactionalStateAndSettlesOnCommitAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        var received = new TaskCompletionSource<AmqpDelivery>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("work")
            {
                SettleMode = AmqpSettleMode.Manual,
            },
            (
                delivery,
                _) =>
            {
                received.TrySetResult(delivery);
                return ValueTask.CompletedTask;
            },
            ct);

        var consumerLink = broker.Connection.GetLink("/queues/work");
        var deliveryId = broker.Connection.Deliver(consumerLink, new AmqpMessage("job"u8.ToArray()));
        var delivery = await received.Task.WaitAsync(ct);

        await using var tx = await client.BeginTransactionAsync(ct);
        delivery.Accept(tx);
        delivery.IsSettled.Should().BeFalse("delivery remains unsettled until discharge");

        var txnDispositions = await WaitForFramesAsync(
            broker.Connection,
            PerformativeCode.Disposition,
            expected: 1,
            ct);
        var retired = txnDispositions[0];
        retired[0].AsBoolean().Should().BeTrue();
        retired[1].AsInt64().Should().Be(deliveryId);
        retired[3].AsBoolean().Should().BeFalse("transactional retirement sends settled=false");
        var state = retired[4].AsDescribed();
        state.Descriptor.AsUInt64().Should().Be(PerformativeCode.TransactionalState);
        state.Value.AsList()[0].AsBinary().Span.SequenceEqual(tx.Id.Span).Should().BeTrue();
        state.Value.AsList()[1].AsDescribed().Descriptor.AsUInt64().Should().Be(PerformativeCode.Accepted);

        // Simulate broker sending remote settlement upon commit before CommitAsync completes.
        broker.Connection.Send(consumerLink.Channel, PerformativeCode.Disposition, false, deliveryId, deliveryId, true);
        await tx.CommitAsync(ct);

        delivery.IsSettled.Should().BeTrue();
        delivery.IsTimedOut.Should().BeFalse("broker settlement of transactional delivery is not a timeout");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task TransactionalDeliveryRetirementRevertsOnRollbackSoDeliveryCanBeSettledAgainAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        var received = new TaskCompletionSource<AmqpDelivery>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("work")
            {
                SettleMode = AmqpSettleMode.Manual,
            },
            (
                delivery,
                _) =>
            {
                received.TrySetResult(delivery);
                return ValueTask.CompletedTask;
            },
            ct);

        var consumerLink = broker.Connection.GetLink("/queues/work");
        broker.Connection.Deliver(consumerLink, new AmqpMessage("job"u8.ToArray()));
        var delivery = await received.Task.WaitAsync(ct);

        await using (var tx = await client.BeginTransactionAsync(ct))
        {
            tx.Discard(
                delivery,
                new AmqpMap
                {
                    ["x-reason"] = "retry",
                });
            await tx.RollbackAsync(ct);
        }

        delivery.IsSettled.Should().BeFalse("rolled-back retirement must revert delivery to unsettled");
        delivery.Accept();
        delivery.IsSettled.Should().BeTrue();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task BrokerRejectingCommitThrowsBrokerExceptionWithTransactionConditionAndRevertsDeliveriesAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        var received = new TaskCompletionSource<AmqpDelivery>(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (frame.Code != PerformativeCode.Transfer)
            {
                return false;
            }

            var link = connection.Links.Single(l => l.Channel == frame.Channel && l.Handle == (uint)frame[0].AsInt64());
            if (!link.IsCoordinator)
            {
                return false;
            }

            var view = AmqpMessageView.Parse(frame.Payload);
            if (view.ValueBody.AsDescribed().Descriptor.AsUInt64() != PerformativeCode.Discharge)
            {
                return false;
            }

            connection.Settle(
                link,
                (uint)frame[1].AsInt64(),
                last: null,
                PerformativeCode.Rejected,
                BrokerFrame.Error(ErrorCondition.TransactionRollback, "resource rolled back"));
            return true;
        };

        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("work")
            {
                SettleMode = AmqpSettleMode.Manual,
            },
            (
                delivery,
                _) =>
            {
                received.TrySetResult(delivery);
                return ValueTask.CompletedTask;
            },
            ct);

        broker.Connection.Deliver(broker.Connection.GetLink("/queues/work"), new AmqpMessage("job"u8.ToArray()));
        var delivery = await received.Task.WaitAsync(ct);

        await using var tx = await client.BeginTransactionAsync(ct);
        delivery.Requeue(tx);

        var commit = () => tx.CommitAsync(ct);
        var ex = await commit.Should().ThrowAsync<BrokerException>();
        ex.Which.Condition.Should().Be(ErrorCondition.TransactionRollback);
        tx.IsCompleted.Should().BeTrue();
        delivery.IsSettled.Should().BeFalse();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task UsingCompletedTransactionOrCrossConnectionPublisherThrowsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new FakeBroker(ct);
        await using var client1 = broker.CreateClient();
        await using var client2 = broker.CreateClient();
        await using var publisher1 = await client1.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("q"),
            },
            ct);
        await using var publisher2 = await client2.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("q"),
            },
            ct);

        await using var tx = await client1.BeginTransactionAsync(ct);
        var wrongConnection = async () => await tx.PublishAsync(publisher2, "x"u8.ToArray(), ct);
        await wrongConnection.Should().ThrowAsync<InvalidOperationException>();

        await tx.CommitAsync(ct);
        var secondCommit = () => tx.CommitAsync(ct);
        var publishAfterCommit = async () => await tx.PublishAsync(publisher1, "x"u8.ToArray(), ct);

        await secondCommit.Should().ThrowAsync<InvalidOperationException>();
        await publishAfterCommit.Should().ThrowAsync<InvalidOperationException>();
    }

    private static async Task<IReadOnlyList<BrokerFrame>> WaitForFramesAsync(
        BrokerConnection connection,
        ulong code,
        int expected,
        CancellationToken ct)
    {
        while (connection.GetFrames(code).Count < expected)
        {
            await Task.Delay(5, ct);
        }

        return connection.GetFrames(code);
    }
}
