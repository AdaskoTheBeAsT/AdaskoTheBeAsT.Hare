using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Channels;

public sealed class ConsumeTest
{
    private static readonly Amqp091ConsumerOptions Options = new()
    {
        Queue = "q",
        ConsumerTag = "c",
    };

    [Fact(Timeout = Limits.Test)]
    public async Task HandsAMessageToTheHandlerAndAcknowledgesItAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var received = new ConcurrentQueue<string>();
        await using var consumer = await channel.ConsumeAsync(
            Options with
            {
                Prefetch = 7,
            },
            (
                delivery,
                _) =>
            {
                received.Enqueue(
                    $"{delivery.ConsumerTag} {delivery.Exchange} {delivery.RoutingKey} {delivery.Redelivered} "
                    + $"{delivery.Properties.MessageId} {Encoding.UTF8.GetString(delivery.Body.Span)}");
                return ValueTask.CompletedTask;
            });
        var subscription = await broker.WaitForSubscriptionAsync();

        subscription.Deliver(
            1,
            "one",
            new Amqp091Properties
            {
                MessageId = "m",
            });
        subscription.Deliver(2);

        await broker.Connection.WaitForSettlementsAsync(2);
        received.Should().Equal("c exchange key False m one", "c exchange key False  ");
        broker.Connection.Settlements.Should().Equal("ack 1", "ack 2");
        (consumer.ConsumerTag, consumer.Queue, consumer.CloseReason).Should().Be(("c", "q", null));
        ReadPrefetch(broker.Connection.Sent(MethodIds.BasicQos).Single()).Should().Be(7);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ManualAckInsideAutoAckBurstPreservesSettlementOrderAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        await using var consumer = await channel.ConsumeAsync(
            Options with
            {
                Prefetch = 64,
            },
            static (
                delivery,
                _) =>
            {
                if (delivery.DeliveryTag == 2)
                {
                    delivery.Ack();
                }

                return ValueTask.CompletedTask;
            });
        var subscription = await broker.WaitForSubscriptionAsync();

        subscription.Deliver(1);
        subscription.Deliver(2);
        subscription.Deliver(3);

        await broker.Connection.WaitForSettlementsAsync(3);
        broker.Connection.Settlements.Should().Equal("ack 1", "ack 2", "ack 3");
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(5000, 100_000, 100_000)]
    [InlineData(5000, 5000, 7)]
    [InlineData(5000, 4999, 100_000)]
    [InlineData(300_000, 100_000, 65_000)]
    [InlineData(5000, 1, 100_000)]
    public async Task PutsSplitBodiesTogetherAsync(
        int size,
        int frameSize,
        int packetSize)
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var body = Enumerable.Range(0, size).Select(i => (byte)(i * 7)).ToArray();
        var received = new ConcurrentQueue<byte[]>();
        await using var consumer = await channel.ConsumeAsync(
            Options,
            (
                delivery,
                _) =>
            {
                received.Enqueue(delivery.Body.ToArray());
                return ValueTask.CompletedTask;
            });
        var subscription = await broker.WaitForSubscriptionAsync();

        byte[] data =
        [
            .. Wire.Delivery(subscription.Channel, "c", 1, body, partSize: frameSize),
            .. Wire.Delivery(subscription.Channel, "c", 2, [1], partSize: frameSize),
        ];
        foreach (var packet in data.Chunk(packetSize))
        {
            subscription.Connection.Send(packet);
        }

        await broker.Connection.WaitForSettlementsAsync(2);
        received.First().Should().Equal(body);
        received.Last().Should().Equal(1);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(Amqp091HandlerErrorAction.Requeue, "reject 1 requeue")]
    [InlineData(Amqp091HandlerErrorAction.Discard, "reject 1")]
    public async Task SettlesAMessageWhoseHandlerFailedByTheOptionAsync(
        Amqp091HandlerErrorAction action,
        string expected)
    {
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        using var metrics = new MetricRecorder();
        await using var client = new Amqp091Client(broker.CreateOptions(), log, metrics);
        await using var channel = await OpenAsync(client);
        await using var consumer = await channel.ConsumeAsync(
            Options with
            {
                OnHandlerError = action,
            },
            static (
                delivery,
                _) =>
            {
                if (delivery.DeliveryTag == 1)
                {
                    throw new InvalidOperationException("no");
                }

                return ValueTask.CompletedTask;
            });
        var subscription = await broker.WaitForSubscriptionAsync();

        subscription.Deliver(1);
        subscription.Deliver(2);

        await broker.Connection.WaitForSettlementsAsync(2);
        broker.Connection.Settlements.Should().Equal(expected, "ack 2");
        log.Texts(220).Should().ContainSingle().Which.Should().Contain("'c'").And.Contain("'key'");
        metrics[HareDiagnosticNames.HandlerErrors].Should().Be(1);
        metrics[HareDiagnosticNames.MessagesConsumed].Should().Be(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task LeavesASettledMessageAloneAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var errors = new ConcurrentQueue<Exception>();
        await using var consumer = await channel.ConsumeAsync(
            Options,
            (
                delivery,
                _) =>
            {
                switch (delivery.DeliveryTag)
                {
                    case 1:
                        delivery.Ack();
                        break;
                    case 2:
                        delivery.Nack();
                        break;
                    case 3:
                        delivery.Nack(requeue: false);
                        break;
                    case 4:
                        delivery.Reject();
                        break;
                    default:
                        delivery.Reject(requeue: false);
                        break;
                }

                delivery.IsSettled.Should().BeTrue();
                errors.Enqueue(
                    delivery.Invoking(d => d.Ack()).Should().ThrowExactly<InvalidOperationException>().Which);
                return delivery.DeliveryTag == 5 ? throw new InvalidOperationException("no") : ValueTask.CompletedTask;
            });
        var subscription = await broker.WaitForSubscriptionAsync();

        for (var tag = 1UL; tag <= 5; tag++)
        {
            subscription.Deliver(tag);
        }

        await broker.Connection.WaitForSettlementsAsync(5);
        await consumer.DisposeAsync();
        broker.Connection.Settlements
            .Should()
            .Equal("ack 1", "nack 2 requeue", "nack 3", "reject 4 requeue", "reject 5");
        errors.Should().HaveCount(5);
        errors.First().Message.Should().Contain("Delivery 1 ");
        channel.IsOpen.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ManualModeSettlesAfterTheHandlerReturnedAsync()
    {
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(loggerFactory: log);
        await using var channel = await OpenAsync(client);
        var receipts = new ConcurrentQueue<Amqp091DeliveryReceipt>();
        await using var consumer = await channel.ConsumeAsync(
            Options with
            {
                AcknowledgeMode = Amqp091AcknowledgeMode.Manual,
            },
            (
                delivery,
                _) =>
            {
                receipts.Enqueue(delivery.Receipt);
                return delivery.DeliveryTag == 1
                    ? throw new InvalidOperationException("no")
                    : ValueTask.CompletedTask;
            });
        var subscription = await broker.WaitForSubscriptionAsync();
        for (var tag = 1UL; tag <= 3; tag++)
        {
            subscription.Deliver(tag);
        }

        await Eventually.TrueAsync(() => receipts.Count == 3, "all messages were handled");
        broker.Connection.Settlements.Should().BeEmpty();
        log.Texts(220).Should().ContainSingle();

        var all = receipts.ToArray();
        all[2].Ack();
        all[1].Nack();
        all[0].Reject(requeue: false);

        all[2].Invoking(receipt => receipt.Ack()).Should().ThrowExactly<InvalidOperationException>();
        await broker.Connection.WaitForSettlementsAsync(3);
        broker.Connection.Settlements.Should().Equal("ack 3", "nack 2 requeue", "reject 1");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task OneAcknowledgementCanCoverManyMessagesAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        gate.Open();
        await using var consumer = await channel.ConsumeAsync(
            Options with
            {
                AcknowledgeMode = Amqp091AcknowledgeMode.Manual,
            },
            gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        for (var tag = 1UL; tag <= 6; tag++)
        {
            subscription.Deliver(tag);
        }

        await Eventually.TrueAsync(() => gate.Calls == 6, "all messages were handled");
        channel.Ack(3, multiple: true);
        channel.Invoking(c => c.Ack(2)).Should().ThrowExactly<InvalidOperationException>();
        channel.Nack(5, multiple: true, requeue: false);
        channel.Ack(0, multiple: true);
        channel.Invoking(c => c.Reject(6)).Should().ThrowExactly<InvalidOperationException>();
        channel.Ack(0, multiple: true);

        await broker.Connection.WaitForSettlementsAsync(4);
        broker.Connection.Settlements.Should()
            .Equal("ack 3 multiple", "nack 5 multiple", "ack 0 multiple", "ack 0 multiple");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task OneHandlerKeepsTheOrderAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var received = new ConcurrentQueue<string>();
        var running = 0;
        var overlaps = 0;
        await using var consumer = await channel.ConsumeAsync(
            Options with
            {
                Prefetch = 1000,
            },
            async (
                delivery,
                _) =>
            {
                overlaps += Interlocked.Increment(ref running) - 1;
                await Task.Yield();
                received.Enqueue(Encoding.UTF8.GetString(delivery.Body.Span));
                Interlocked.Decrement(ref running);
            });
        var subscription = await broker.WaitForSubscriptionAsync();

        for (var i = 1; i <= 1000; i++)
        {
            subscription.Deliver((ulong)i, Names.Of("m", i));
        }

        await broker.Connection.WaitForSettlementsAsync(1000);
        received.Should().Equal(Enumerable.Range(1, 1000).Select(i => Names.Of("m", i)));
        overlaps.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RunsAsManyHandlersAsConfiguredAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        await using var consumer = await channel.ConsumeAsync(
            Options with
            {
                Concurrency = 4,
            },
            gate.HandleAsync);
        var subscription = await broker.WaitForSubscriptionAsync();
        for (var tag = 1UL; tag <= 10; tag++)
        {
            subscription.Deliver(tag);
        }

        await Eventually.TrueAsync(() => gate.Calls == 4, "four handlers run");
        await Task.Delay(50);
        gate.Calls.Should().Be(4);
        broker.Connection.Settlements.Should().BeEmpty();
        gate.Open();

        await broker.Connection.WaitForSettlementsAsync(10);
        broker.Connection.Settlements.Order(StringComparer.Ordinal)
            .Should()
            .Equal(
                Enumerable.Range(1, 10)
                    .Select(i => string.Create(CultureInfo.InvariantCulture, $"ack {i}"))
                    .Order(StringComparer.Ordinal));
    }

    [Fact(Timeout = Limits.Test)]
    public async Task WithoutAcknowledgementNothingIsSettledAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var errors = new ConcurrentQueue<Exception>();
        await using var consumer = await channel.ConsumeAsync(
            Options with
            {
                AcknowledgeMode = Amqp091AcknowledgeMode.None,
            },
            (
                delivery,
                _) =>
            {
                errors.Enqueue(delivery.Invoking(d => d.Ack()).Should().Throw<InvalidOperationException>().Which);
                return ValueTask.CompletedTask;
            });
        var subscription = await broker.WaitForSubscriptionAsync();

        subscription.NoAck.Should().BeTrue();
        subscription.Deliver(1);
        subscription.Deliver(2);

        await Eventually.TrueAsync(() => errors.Count == 2, "both messages were handled");
        await consumer.DisposeAsync();
        broker.Connection.Settlements.Should().BeEmpty();
        broker.Connection.Sent(MethodIds.BasicQos).Should().BeEmpty();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RefusesASecondConsumerWithTheSameTagAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);
        var gate = new HandlerGate();
        gate.Open();
        await using var consumer = await channel.ConsumeAsync(Options, gate.HandleAsync);

        await channel.Invoking(c => c.ConsumeAsync(Options, gate.HandleAsync))
            .Should()
            .ThrowAsync<ArgumentException>();

        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1);
        await broker.Connection.WaitForSettlementsAsync(1);
        broker.Subscriptions.Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ReportsAQueueThatDoesNotExistAsync()
    {
        var broker = new TestBroker();
        broker.On(
            MethodIds.BasicConsume,
            static (
                    connection,
                    frame) =>
                connection.Send(Wire.Close(frame.Channel, 404, "NOT_FOUND - no queue 'q'", frame.Method)));
        await using var client = broker.CreateClient();
        await using var channel = await OpenAsync(client);

        var error = await channel.Invoking(c => c.ConsumeAsync(Options, new HandlerGate().HandleAsync))
            .Should()
            .ThrowAsync<Amqp091BrokerException>();

        (error.Which.Code, error.Which.IsTransient).Should().Be((404, false));
        channel.CloseReason.Should().BeSameAs(error.Which);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task LogsAMessageForAnUnknownConsumerAsync()
    {
        var broker = new TestBroker();
        using var log = new RecordingLoggerFactory();
        await using var client = broker.CreateClient(loggerFactory: log);
        await using var channel = await OpenAsync(client);

        broker.Connection.Send(Wire.Delivery(1, "stranger", 1, [1, 2, 3]));

        await Eventually.TrueAsync(() => log.Texts(213).Length == 1, "the message was logged");
        channel.IsOpen.Should().BeTrue();
    }

    private static int ReadPrefetch(BrokerFrame frame)
    {
        var arguments = frame.Arguments;
        _ = arguments.ReadUInt32();
        return arguments.ReadUInt16();
    }

    private static async Task<Amqp091Channel> OpenAsync(Amqp091Client client)
    {
        var connection = await client.GetConnectionAsync();
        return await connection.OpenChannelAsync();
    }
}
