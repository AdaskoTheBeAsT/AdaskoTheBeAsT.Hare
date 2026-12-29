using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Resilience;

public sealed class ConsumerTest
{
    private static readonly Amqp091ConsumerOptions Options = new()
    {
        Queue = "q",
    };

    [Fact(Timeout = Limits.Test)]
    public async Task SubscribesAgainAfterEveryLostConnectionAsync()
    {
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(loggerFactory: log);
        var gate = new HandlerGate();
        gate.Open();
        await using var consumer = await client.ConsumeAsync(Options, gate.HandleAsync);

        for (var i = 1; i <= 5; i++)
        {
            var subscription = await broker.WaitForSubscriptionAsync(i);
            subscription.Tag.Should().Be(consumer.ConsumerTag);
            subscription.Deliver(1);
            await subscription.Connection.WaitForSettlementsAsync(1);
            subscription.Connection.Drop();
        }

        await broker.WaitForSubscriptionAsync(6);
        gate.Calls.Should().Be(5);
        log.Texts(223).Should().HaveCount(5);
        consumer.Completion.IsCompleted.Should().BeFalse();
        await consumer.DisposeAsync();
        consumer.CloseReason.Should().BeNull();
        consumer.Completion.IsCompletedSuccessfully.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task SubscriptionsThatWorkedDoNotMakeTheWaitingLongerAndLongerAsync()
    {
        var policy = new RecordingReconnectPolicy();
        var broker = new TestBroker();
        await using var client = broker.CreateClient(options => options with
        {
            ReconnectPolicy = policy,
        });
        await using var consumer = await client.ConsumeAsync(Options, new HandlerGate().HandleAsync);

        for (var i = 1; i <= 8; i++)
        {
            var subscription = await broker.WaitForSubscriptionAsync(i);
            subscription.Connection.Drop();
        }

        // The consumer and the connection of the client ask the same policy.
        await broker.WaitForSubscriptionAsync(9);
        policy.Attempts.Should().HaveCount(16).And.OnlyContain(attempt => attempt <= 3);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task WaitsForTheRunningHandlerBeforeItSubscribesAgainAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var gate = new HandlerGate();
        await using var consumer = await client.ConsumeAsync(Options, gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1);
        await gate.Entered;

        subscription.Connection.Drop();
        await broker.WaitForConnectionAsync(2);
        await Task.Delay(50);
        broker.Subscriptions.Should().ContainSingle();
        gate.Open();

        await broker.WaitForSubscriptionAsync(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task SubscribesAgainWhenTheQueueComesBackAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var gate = new HandlerGate();
        gate.Open();
        await using var consumer = await client.ConsumeAsync(Options, gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();

        broker.On(
            MethodIds.BasicConsume,
            static (
                    connection,
                    frame) =>
                connection.Send(Wire.Close(frame.Channel, 404, "NOT_FOUND - no queue 'q'", frame.Method)));
        broker.Connection.Send(
            Wire.Method(
                subscription.Channel,
                MethodIds.BasicCancel,
                writer =>
                {
                    writer.WriteShortString(subscription.Tag);
                    writer.WriteBits(true);
                }));
        await broker.Connection.WaitForAsync(MethodIds.BasicConsume, 4);
        broker.On(MethodIds.BasicConsume, broker.AcceptConsumer);

        (await broker.WaitForSubscriptionAsync(2)).Deliver(1);
        await broker.Connection.WaitForSettlementsAsync(1);
        broker.Connections.Should().ContainSingle();
        await Eventually.TrueAsync(
            () => broker.Connection.Sent(MethodIds.ChannelOpen).Length
                  == broker.Connection.Sent(MethodIds.BasicConsume).Length,
            "each attempt had its own channel");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsAMissingQueueToTheFirstCallerAsync()
    {
        var broker = new TestBroker();
        broker.On(
            MethodIds.BasicConsume,
            static (
                    connection,
                    frame) =>
                connection.Send(Wire.Close(frame.Channel, 404, "NOT_FOUND - no queue 'q'", frame.Method)));
        await using var client = broker.CreateClient();

        (await client.Invoking(c => c.ConsumeAsync(Options, new HandlerGate().HandleAsync))
                .Should()
                .ThrowAsync<Amqp091BrokerException>()).Which.Code.Should()
            .Be(404);

        broker.Connection.Sent(MethodIds.BasicConsume).Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task EndsWhenRepeatingCannotHelpAsync()
    {
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(loggerFactory: log);
        await using var consumer = await client.ConsumeAsync(Options, new HandlerGate().HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();

        broker.On(
            MethodIds.BasicConsume,
            static (
                    connection,
                    frame) =>
                connection.Send(Wire.Close(frame.Channel, 403, "ACCESS_REFUSED", frame.Method)));
        subscription.Connection.Drop();
        await consumer.Completion;

        consumer.CloseReason.Should().BeOfType<Amqp091BrokerException>().Which.Code.Should().Be(403);
        log.Texts(224).Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CallerCanStopWaitingForTheFirstSubscriptionAsync()
    {
        var broker = new TestBroker
        {
            OnGreeting = static connection => connection.Drop(),
        };
        await using var client = broker.CreateClient();
        using var stop = new System.Threading.CancellationTokenSource();

        var consuming = client.ConsumeAsync(Options, new HandlerGate().HandleAsync, stop.Token);
        await broker.WaitForConnectionAsync(2);
        await stop.CancelAsync();

        await consuming.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task DisposeOfTheClientEndsConsumersInEveryStateAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        var client = broker.CreateClient(
            static options => options with
            {
                CloseTimeout = TimeSpan.FromSeconds(5),
            },
            timeProvider: time);
        await using (client)
        {
            var gate = new HandlerGate();
            var consumer = await client.ConsumeAsync(Options, gate.HandleAsync);
            var subscription = await broker.WaitForSubscriptionAsync();

            // A broker that is stuck on a queue does not answer the later requests of that channel either.
            broker.Ignore(MethodIds.BasicConsume);
            broker.On(
                MethodIds.BasicCancel,
                (
                    connection,
                    frame) =>
                {
                    if (frame.Channel == subscription.Channel)
                    {
                        connection.Send(
                            Wire.Method(
                                frame.Channel,
                                MethodIds.BasicCancelOk,
                                writer => writer.WriteShortString(subscription.Tag)));
                    }
                });
            var pending = client.ConsumeAsync(Options, gate.HandleAsync);
            await broker.Connection.WaitForAsync(MethodIds.BasicConsume, 2);
            subscription.Deliver(1);
            await gate.Entered;

            var closing = Enumerable.Range(0, 10)
                .Select(_ => Task.Run(async () => await client.DisposeAsync()))
                .ToArray();
            await broker.Connection.WaitForAsync(MethodIds.BasicCancel, 2);
            gate.Open();
            await broker.Connection.WaitForSettlementsAsync(1);
            for (var seconds = 0; seconds < 10; seconds++)
            {
                time.Advance(TimeSpan.FromSeconds(1));
                await Task.Delay(20);
            }

            await Task.WhenAll(closing);

            await pending.Invoking(t => t).Should().ThrowAsync<ObjectDisposedException>();
            broker.Connection.Settlements.Should().Equal("ack 1");
            consumer.Completion.IsCompletedSuccessfully.Should().BeTrue();
        }

        broker.Transports.OpenCount.Should().Be(0);
        await client.Invoking(c => c.ConsumeAsync(Options, new HandlerGate().HandleAsync))
            .Should()
            .ThrowAsync<ObjectDisposedException>();
    }
}
