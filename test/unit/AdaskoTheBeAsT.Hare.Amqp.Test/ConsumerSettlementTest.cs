using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>What the broker hears about delivered messages.</summary>
public sealed class ConsumerSettlementTest
{
    private const int TestTimeout = 30_000;
    private const int HandlerFailedEvent = 403;
    private const int MessageTimedOutEvent = 410;
    private const string Address = "/queues/q";

    private static readonly AmqpConsumerOptions FromQueue = new("q");
    private static readonly byte[] Body = [1, 2, 3];

    [Theory(Timeout = TestTimeout)]
    [InlineData(1)]
    [InlineData(3)]
    public async Task HandledMessageIsAcceptedAsync(int parts)
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var bodies = new ConcurrentQueue<byte[]>();
        await using var consumer = await client.ConsumeAsync(
            FromQueue,
            (
                delivery,
                _) =>
            {
                bodies.Enqueue(delivery.Body.ToArray());
                return ValueTask.CompletedTask;
            });
        var body = Enumerable.Range(0, 5_000).Select(i => (byte)i).ToArray();

        broker.Connection.Deliver(broker.Connection.GetLink(Address), new AmqpMessage(body), parts: parts);

        var disposition = await GetDispositionAsync(broker);
        disposition[0].AsBoolean().Should().BeTrue();
        disposition[1].AsInt64().Should().Be(0);
        disposition[2].AsInt64().Should().Be(0);
        disposition[3].AsBoolean().Should().BeTrue();
        GetOutcome(disposition).Should().Be(PerformativeCode.Accepted);
        bodies.Should().ContainSingle().Which.Should().Equal(body);
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(AmqpHandlerErrorAction.Requeue, PerformativeCode.Modified)]
    [InlineData(AmqpHandlerErrorAction.Discard, PerformativeCode.Rejected)]
    public async Task HandlerErrorIsSettledByTheConfiguredRuleAsync(
        AmqpHandlerErrorAction action,
        ulong expected)
    {
        var logger = new RecordingLogger();
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient(loggerFactory: logger);
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                OnHandlerError = action,
            },
            (
                _,
                _) => throw new InvalidOperationException("The handler failed."));

        broker.Connection.Deliver(broker.Connection.GetLink(Address), new AmqpMessage(Body));

        var disposition = await GetDispositionAsync(broker);
        GetOutcome(disposition).Should().Be(expected);
        logger.Events.Should().Contain(HandlerFailedEvent);
        if (expected == PerformativeCode.Modified)
        {
            disposition[4].AsDescribed().Value.AsList()[0].AsBoolean().Should().BeTrue("the delivery failed");
        }
    }

    [Fact(Timeout = TestTimeout)]
    public async Task HandlerDecidesAsync()
    {
        var annotations = new AmqpMap
        {
            ["x-reason"] = "late",
        };
        Action<AmqpDelivery>[] decisions =
        [
            delivery => delivery.Accept(),
            delivery => delivery.Requeue(),
            delivery => delivery.Discard(),
            delivery => delivery.Requeue(annotations),
            delivery => delivery.Discard(annotations),
        ];
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var errors = new ConcurrentQueue<Exception>();
        var number = 0;
        await using var consumer = await client.ConsumeAsync(
            FromQueue,
            (
                delivery,
                _) =>
            {
                decisions[number++](delivery);
                delivery.IsSettled.Should().BeTrue();
                errors.Enqueue(
                    delivery.Invoking(value => value.Accept()).Should().Throw<InvalidOperationException>().Which);
                return ValueTask.CompletedTask;
            });

        var dispositions = new List<BrokerFrame>();
        foreach (var decision in decisions)
        {
            broker.Connection.Deliver(broker.Connection.GetLink(Address), new AmqpMessage(Body));
            dispositions.Add(await GetDispositionAsync(broker, dispositions.Count));
        }

        dispositions.Select(GetOutcome)
            .Should()
            .Equal(
                PerformativeCode.Accepted,
                PerformativeCode.Released,
                PerformativeCode.Rejected,
                PerformativeCode.Modified,
                PerformativeCode.Modified);
        dispositions[3][4].AsDescribed().Value.AsList()[1].AsBoolean().Should().BeFalse();
        dispositions[4][4].AsDescribed().Value.AsList()[1].AsBoolean().Should().BeTrue("another queue should get it");
        dispositions[4][4].AsDescribed().Value.AsList()[2].AsMap()["x-reason"].AsString().Should().Be("late");
        await Eventually.TrueAsync(() => errors.Count == decisions.Length, "all handlers return");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task WrongAnnotationsLeaveTheMessageUnsettledAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var errors = new ConcurrentQueue<Exception>();
        await using var consumer = await client.ConsumeAsync(
            FromQueue,
            (
                delivery,
                _) =>
            {
                foreach (var annotations in new[]
                         {
                             new AmqpMap
                             {
                                 ["reason"] = "late",
                             },
                             new AmqpMap
                             {
                                 ["x-reason"] = new string('a', 200_000),
                             },
                         })
                {
                    errors.Enqueue(
                        delivery.Invoking(value => value.Requeue(annotations))
                            .Should()
                            .Throw<ArgumentException>()
                            .Which);
                    delivery.IsSettled.Should().BeFalse();
                }

                return ValueTask.CompletedTask;
            });

        broker.Connection.Deliver(broker.Connection.GetLink(Address), new AmqpMessage(Body));

        GetOutcome(await GetDispositionAsync(broker)).Should().Be(PerformativeCode.Accepted);
        errors.Should().HaveCount(2);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ManualMessageIsSettledAfterTheHandlerAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var deliveries = new ConcurrentQueue<AmqpDelivery>();
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                SettleMode = AmqpSettleMode.Manual,
            },
            (
                delivery,
                _) =>
            {
                deliveries.Enqueue(delivery);
                return ValueTask.CompletedTask;
            });
        var link = broker.Connection.GetLink(Address);
        broker.Connection.Deliver(link, new AmqpMessage(Body));
        broker.Connection.Deliver(link, new AmqpMessage(Body));
        await Eventually.TrueAsync(() => deliveries.Count == 2, "both messages are handled");
        await client.Management.DeleteQueueAsync("barrier");
        broker.Connection.GetFrames(PerformativeCode.Disposition).Should().BeEmpty();

        // The second handler started after the first one returned, so the content of the first is gone.
        var both = deliveries.ToArray();
        both[0].Invoking(delivery => delivery.Body).Should().Throw<InvalidOperationException>();
        both[1].Accept();
        (await GetDispositionAsync(broker))[1].AsInt64().Should().Be(1);
        both[0].Requeue();
        (await GetDispositionAsync(broker, index: 1))[1].AsInt64().Should().Be(0);
        both.Should().OnlyContain(delivery => delivery.IsSettled);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PreSettledMessagesNeedNoAnswerAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var errors = new ConcurrentQueue<Exception>();
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                SettleMode = AmqpSettleMode.PreSettled,
                Credit = 4,
            },
            (
                delivery,
                _) =>
            {
                errors.Enqueue(
                    delivery.Invoking(value => value.Accept()).Should().Throw<InvalidOperationException>().Which);
                return ValueTask.CompletedTask;
            });
        var link = broker.Connection.GetLink(Address);

        for (var i = 0; i < 20; i++)
        {
            var next = i + 1;
            broker.Connection.Deliver(link, new AmqpMessage(Body), isSettled: true);
            await Eventually.TrueAsync(() => errors.Count == next, "the message is handled");
        }

        await client.Management.DeleteQueueAsync("barrier");
        broker.Connection.GetFrames(PerformativeCode.Disposition).Should().BeEmpty();
        var attach = broker.Connection.GetFrames(PerformativeCode.Attach).First(frame => frame.Channel == link.Channel);
        attach[3].AsInt64().Should().Be(1);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task AnswersOfOneOutcomeShareAFrameAsync()
    {
        const int Count = 50;
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var handled = 0;
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                Credit = 1_000,
            },
            (
                _,
                _) =>
            {
                handled++;
                return ValueTask.CompletedTask;
            });
        var link = broker.Connection.GetLink(Address);
        await Eventually.TrueAsync(() => link.Credit == 1_000, "the client gives credit");
        var release = new TaskCompletionSource();

        broker.Connection.Transport.BlockWritesUntil(release.Task);
        for (var i = 0; i < Count; i++)
        {
            broker.Connection.Deliver(link, new AmqpMessage(Body));
        }

        await Eventually.TrueAsync(() => handled == Count, "all messages are handled");
        release.SetResult();
        await Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Disposition)
                .Any(frame => frame[2].AsInt64() == Count - 1),
            "all messages are settled");

        var ranges = broker.Connection.GetFrames(PerformativeCode.Disposition);
        ranges.Count.Should().BeLessThan(5);
        ranges.SelectMany(frame => GetRange(frame)).Should().Equal(Enumerable.Range(0, Count));
    }

    [Fact(Timeout = TestTimeout)]
    public async Task TimedOutMessagesAreNotHandledAsync()
    {
        var logger = new RecordingLogger();
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient(loggerFactory: logger);
        var deliveries = new ConcurrentQueue<AmqpDelivery>();
        var release = new TaskCompletionSource();
        await using var consumer = await client.ConsumeAsync(
            FromQueue,
            async (
                delivery,
                _) =>
            {
                deliveries.Enqueue(delivery);
                await release.Task;
            });
        var link = broker.Connection.GetLink(Address);
        broker.Connection.Deliver(link, new AmqpMessage(Body));
        broker.Connection.Deliver(link, new AmqpMessage(Body));
        await Eventually.TrueAsync(() => !deliveries.IsEmpty, "the first handler starts");
        var delivery = deliveries.Single();
        delivery.IsTimedOut.Should().BeFalse();

        broker.Connection.Send(
            link.Channel,
            PerformativeCode.Disposition,
            false,
            0u,
            1u,
            false,
            BrokerFrame.Describe(PerformativeCode.Released));
        await Eventually.TrueAsync(() => delivery.IsTimedOut, "the client learns about the timeout");
        release.SetResult();

        var outcomes = new[]
        {
            await GetDispositionAsync(broker),
            await GetDispositionAsync(broker, index: 1),
        };
        outcomes.Select(GetOutcome).Should().Equal(PerformativeCode.Accepted, PerformativeCode.Released);
        deliveries.Should().ContainSingle();
        logger.Events.Count(number => number == MessageTimedOutEvent).Should().Be(2);

        // Later messages are not affected.
        broker.Connection.Deliver(link, new AmqpMessage(Body));
        GetOutcome(await GetDispositionAsync(broker, index: 2)).Should().Be(PerformativeCode.Accepted);
    }

    private static async Task<BrokerFrame> GetDispositionAsync(
        FakeBroker broker,
        int index = 0)
    {
        await Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Disposition).Count > index,
            "the client settles the message");
        return broker.Connection.GetFrames(PerformativeCode.Disposition)[index];
    }

    private static ulong GetOutcome(BrokerFrame disposition) => disposition[4].AsDescribed().Descriptor.AsUInt64();

    private static IEnumerable<int> GetRange(BrokerFrame disposition)
    {
        var first = (int)disposition[1].AsInt64();
        return Enumerable.Range(first, (int)disposition[2].AsInt64() - first + 1);
    }
}
