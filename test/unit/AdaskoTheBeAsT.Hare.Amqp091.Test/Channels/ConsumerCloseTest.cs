using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Channels;

public sealed class ConsumerCloseTest
{
    private static readonly Amqp091ConsumerOptions Options = new()
    {
        Queue = "q",
        ConsumerTag = "c",
    };

    [Fact(Timeout = Limits.Test)]
    public async Task WaitsForTheHandlerAndGivesTheRestBackAsync()
    {
        var broker = new TestBroker();
        broker.Ignore(MethodIds.BasicCancel);
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        var consumer = await channel.ConsumeAsync(Options, gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1);
        subscription.Deliver(2);
        await gate.Entered;

        var closing = consumer.DisposeAsync().AsTask();
        await broker.Connection.WaitForAsync(MethodIds.BasicCancel);
        subscription.Deliver(3);
        broker.Connection.Send(Wire.Method(1, MethodIds.BasicCancelOk, static writer => writer.WriteShortString("c")));
        await broker.Connection.WaitForSettlementsAsync(2);
        await Task.Delay(50);
        closing.IsCompleted.Should().BeFalse();
        consumer.Completion.IsCompleted.Should().BeFalse();
        gate.Open();
        await closing;

        await broker.Connection.WaitForSettlementsAsync(3);
        broker.Connection.Settlements.Should().Equal("nack 2 requeue", "nack 3 requeue", "ack 1");
        consumer.Completion.IsCompletedSuccessfully.Should().BeTrue();
        consumer.CloseReason.Should().BeNull();
        gate.DeliveryTags.Should().Equal(1);
        gate.IsStopRequested.Should().BeFalse();
        channel.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ClosingTheClientWaitsForTheHandlerBeforeItDisconnectsAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        await channel.ConsumeAsync(Options, gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1);
        await gate.Entered;

        var closing = client.DisposeAsync().AsTask();
        await broker.Connection.WaitForAsync(MethodIds.BasicCancel);
        await Task.Delay(50);
        broker.Connection.Sent(MethodIds.ChannelClose).Should().BeEmpty();
        gate.Open();
        await closing;

        broker.Connection.Frames
            .Select(frame => frame.Method)
            .Where(method => method is MethodIds.BasicCancel or MethodIds.BasicAck or MethodIds.ChannelClose
                or MethodIds.ConnectionClose)
            .Should()
            .Equal(
                MethodIds.BasicCancel,
                MethodIds.BasicAck,
                MethodIds.ChannelClose,
                MethodIds.ConnectionClose);
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task CancelsAHandlerThatTakesTooLongAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        using var metrics = new MetricRecorder();
        await using var client = new Amqp091Client(broker.CreateOptions(), log, metrics, time);
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        var consumer = await channel.ConsumeAsync(Options, gate.HandleObedientlyAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1);
        await gate.Entered;

        await FinishAsync(consumer.DisposeAsync().AsTask(), time);

        await broker.Connection.WaitForSettlementsAsync(1);
        broker.Connection.Settlements.Should().Equal("nack 1 requeue");
        consumer.Completion.IsCompletedSuccessfully.Should().BeTrue();
        log.Texts(220).Should().BeEmpty();
        log.Texts(221).Should().BeEmpty();
        metrics[HareDiagnosticNames.HandlerErrors].Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task GivesUpOnAHandlerThatIgnoresItsTokenAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(loggerFactory: log, timeProvider: time);
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        var consumer = await channel.ConsumeAsync(Options, gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1);
        await gate.Entered;

        await FinishAsync(client.DisposeAsync().AsTask(), time);

        log.Texts(221).Should().ContainSingle();
        gate.IsStopRequested.Should().BeTrue();
        broker.Transports.OpenCount.Should().Be(0);
        consumer.Completion.IsCompleted.Should().BeFalse();
        gate.Open();
        await consumer.Completion;
        broker.Connection.Settlements.Should().BeEmpty();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EndsWhenTheBrokerCancelsAsync(bool noWait)
    {
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(loggerFactory: log);
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        await using var consumer = await channel.ConsumeAsync(Options, gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1);
        subscription.Deliver(2);
        await gate.Entered;

        broker.Connection.Send(
            Wire.Method(
                1,
                MethodIds.BasicCancel,
                writer =>
                {
                    writer.WriteShortString("c");
                    writer.WriteBits(noWait);
                }));
        await broker.Connection.WaitForSettlementsAsync(1);
        consumer.Completion.IsCompleted.Should().BeFalse();
        gate.Open();
        await consumer.Completion;

        await broker.Connection.WaitForSettlementsAsync(2);
        broker.Connection.Settlements.Should().Equal("nack 2 requeue", "ack 1");
        consumer.CloseReason.Should().BeOfType<Amqp091BrokerException>().Which.IsTransient.Should().BeTrue();
        log.Texts(222).Should().ContainSingle();
        await consumer.DisposeAsync();
        channel.IsOpen.Should().BeTrue();
        broker.Connection.Sent(MethodIds.BasicCancel).Should().BeEmpty();
        broker.Connection.Sent(MethodIds.BasicCancelOk).Should().HaveCount(noWait ? 0 : 1);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EndsWithTheChannelAsync(bool closesOnlyTheChannel)
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        await using var consumer = await channel.ConsumeAsync(Options, gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1);
        subscription.Deliver(2);
        await gate.Entered;

        if (closesOnlyTheChannel)
        {
            broker.Connection.Send(Wire.Close(1, 406, "PRECONDITION_FAILED - timeout"));
        }
        else
        {
            broker.Connection.Drop();
        }

        await channel.Completion;
        consumer.Completion.IsCompleted.Should().BeFalse();
        gate.Open();
        await consumer.Completion;

        gate.Calls.Should().Be(1);
        consumer.CloseReason.Should().BeSameAs(channel.CloseReason);
        consumer.CloseReason.Should()
            .BeOfType(
                closesOnlyTheChannel ? typeof(Amqp091BrokerException) : typeof(ConnectionClosedException));
        broker.Connection.Settlements.Should().BeEmpty();
        channel.Invoking(c => c.Ack(1)).Should().Throw<ConnectionClosedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ManyCallersCanCloseAtTheSameTimeAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        gate.Open();
        var consumer = await channel.ConsumeAsync(Options, gate.HandleAsync);

        await Task.WhenAll(
            Enumerable.Range(0, 20)
                .Select(i => Task.Run(async () =>
                {
                    if (i % 2 == 0)
                    {
                        await consumer.DisposeAsync();
                    }
                    else
                    {
                        await channel.DisposeAsync();
                    }
                })));

        broker.Connection.Sent(MethodIds.BasicCancel).Should().ContainSingle();
        broker.Connection.Sent(MethodIds.ChannelClose).Should().ContainSingle();
        await channel.Invoking(c => c.ConsumeAsync(Options, gate.HandleAsync))
            .Should()
            .ThrowAsync<ConnectionClosedException>();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task WithoutAcknowledgementASlowHandlerStopsTheReaderButNotTheHeartbeatsAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        await using var client = broker.CreateClient(
            static options => options with
            {
                Heartbeat = TimeSpan.FromSeconds(60),
                RequestTimeout = TimeSpan.FromHours(1),
            },
            timeProvider: time);
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        await using var consumer = await channel.ConsumeAsync(
            Options with
            {
                AcknowledgeMode = Amqp091AcknowledgeMode.None,
                Prefetch = 2,
            },
            gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        for (var tag = 1UL; tag <= 10; tag++)
        {
            subscription.Deliver(tag);
        }

        await gate.Entered;
        var declaring = channel.QueueDeclareAsync("q");
        await broker.Connection.WaitForAsync(MethodIds.QueueDeclare);
        for (var i = 0; i < 40; i++)
        {
            time.Advance(TimeSpan.FromSeconds(10));
            await Task.Delay(2);
        }

        declaring.IsCompleted.Should().BeFalse();
        channel.IsOpen.Should().BeTrue();
        broker.Connection.Frames.Count(frame => frame.Type == FrameTypes.Heartbeat).Should().BeGreaterThan(3);
        gate.Open();
        await declaring;
        await Eventually.TrueAsync(() => gate.Calls == 10, "all messages were handled");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task WithoutAcknowledgementTheHandlerGetsAllThatArrivedAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        var consumer = await channel.ConsumeAsync(
            Options with
            {
                AcknowledgeMode = Amqp091AcknowledgeMode.None,
                Prefetch = 3,
            },
            gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        for (var tag = 1UL; tag <= 8; tag++)
        {
            subscription.Deliver(tag);
        }

        await gate.Entered;
        var closing = consumer.DisposeAsync().AsTask();
        await broker.Connection.WaitForAsync(MethodIds.BasicCancel);
        gate.Open();
        await closing;

        gate.DeliveryTags.Should().Equal(1, 2, 3, 4, 5, 6, 7, 8);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ALostConnectionIsNoticedWhileASlowHandlerHoldsUpTheReaderAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker();
        await using var client = broker.CreateClient(
            static options => options with
            {
                Heartbeat = TimeSpan.FromSeconds(60),
            },
            timeProvider: time);
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        var consumer = await channel.ConsumeAsync(
            Options with
            {
                AcknowledgeMode = Amqp091AcknowledgeMode.None,
                Prefetch = 3,
            },
            gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        for (var tag = 1UL; tag <= 8; tag++)
        {
            subscription.Deliver(tag);
        }

        await gate.Entered;
        broker.Connection.Transport.Abort();
        await FinishAsync(channel.Completion, time);

        channel.CloseReason.Should().BeOfType<ConnectionClosedException>();
        consumer.Completion.IsCompleted.Should().BeFalse();
        gate.Open();
        await consumer.Completion;
        gate.DeliveryTags.Should().Equal(Enumerable.Range(1, gate.Calls).Select(i => (ulong)i));
        consumer.CloseReason.Should().BeSameAs(channel.CloseReason);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task WithoutHeartbeatsALostConnectionIsNoticedWhenTheHandlerGoesOnAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        var consumer = await channel.ConsumeAsync(
            Options with
            {
                AcknowledgeMode = Amqp091AcknowledgeMode.None,
                Prefetch = 3,
            },
            gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        for (var tag = 1UL; tag <= 8; tag++)
        {
            subscription.Deliver(tag);
        }

        await gate.Entered;
        broker.Connection.Transport.Abort();
        gate.Open();

        await consumer.Completion;
        channel.CloseReason.Should().BeOfType<ConnectionClosedException>();
    }

    /// <summary>Moves the time until the task has finished.</summary>
    private static async Task FinishAsync(
        Task task,
        FakeTimeProvider time)
    {
        while (!task.IsCompleted)
        {
            time.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(5);
        }

        await task;
    }

    private static async Task<Amqp091Channel> OpenAsync(Amqp091Client client)
    {
        var connection = await client.GetConnectionAsync();
        return await connection.OpenChannelAsync();
    }
}
