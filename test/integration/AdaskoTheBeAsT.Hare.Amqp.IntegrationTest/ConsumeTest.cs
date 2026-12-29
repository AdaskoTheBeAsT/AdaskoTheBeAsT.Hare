using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.IntegrationTest;

public sealed class ConsumeTest
{
    private const int TestTimeout = 90_000;

    private readonly BrokerFixture _fixture;

    public ConsumeTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task FailedMessageIsDeliveredAgainAndCountedAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Quorum);
        await PublishAsync(client, queue, "again");
        var counts = new ConcurrentQueue<uint>();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue),
            (
                delivery,
                _) =>
            {
                counts.Enqueue(delivery.Message.GetHeader()?.DeliveryCount ?? 0);
                return counts.Count < 3
                    ? throw new InvalidOperationException("The handler fails on purpose.")
                    : ValueTask.CompletedTask;
            });

        await Eventually.TrueAsync(() => counts.Count == 3, "the third attempt succeeded");
        await consumer.DisposeAsync();
        counts.Should().Equal(0, 1, 2);
        (await client.Management.DeleteQueueAsync(queue)).Should().Be(0);
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(AmqpQueueType.Classic)]
    [InlineData(AmqpQueueType.Quorum)]
    public async Task DiscardedMessageIsDeadLetteredAsync(AmqpQueueType type)
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var dead = await DeclareAsync(client, AmqpQueueType.Quorum);
        var queue = (await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = TestClients.CreateName("discard"),
                Type = type,
                DeadLetterExchange = string.Empty,
                DeadLetterRoutingKey = dead,
            })).Name;
        await PublishAsync(client, queue, "plain", "annotated", "failed");
        var notes = new ConcurrentQueue<string>();
        await using var source = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue)
            {
                OnHandlerError = AmqpHandlerErrorAction.Discard,
            },
            (
                delivery,
                _) =>
            {
                switch (Encoding.UTF8.GetString(delivery.Body.Span))
                {
                    case "plain":
                        delivery.Discard();
                        break;
                    case "annotated":
                        delivery.Discard(
                            new AmqpMap
                            {
                                ["x-reason"] = "wrong",
                            });
                        break;
                    default:
                        throw new InvalidOperationException("The handler fails on purpose.");
                }

                return ValueTask.CompletedTask;
            });
        await using var target = await client.ConsumeAsync(
            new AmqpConsumerOptions(dead),
            (
                delivery,
                _) =>
            {
                notes.Enqueue(
                    delivery.Message.TryGetMessageAnnotation("x-reason"u8, out var reason)
                        ? reason.AsString()
                        : string.Empty);
                return ValueTask.CompletedTask;
            });

        await Eventually.TrueAsync(() => notes.Count == 3, "all messages were dead-lettered");
        if (type == AmqpQueueType.Quorum)
        {
            notes.Should().Equal(string.Empty, "wrong", string.Empty);
        }
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RequeuedMessageKeepsItsAnnotationsAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Quorum);
        await PublishAsync(client, queue, "requeue");
        var notes = new ConcurrentQueue<long>();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue),
            (
                delivery,
                _) =>
            {
                var note = delivery.Message.TryGetMessageAnnotation("x-try"u8, out var value) ? value.AsInt64() : 0;
                notes.Enqueue(note);
                if (note == 0)
                {
                    delivery.Requeue(
                        new AmqpMap
                        {
                            ["x-try"] = 1L,
                        });
                }
                else if (notes.Count == 2)
                {
                    delivery.Requeue();
                }

                return ValueTask.CompletedTask;
            });

        await Eventually.TrueAsync(() => notes.Count == 3, "the message came back twice");
        notes.Should().Equal(0, 1, 1);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ManualModeSettlesLaterAndLimitsTheMessagesAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Quorum);
        await PublishAsync(client, queue, Enumerable.Range(0, 30).Select(ToText).ToArray());
        var deliveries = new ConcurrentQueue<AmqpDelivery>();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue)
            {
                SettleMode = AmqpSettleMode.Manual,
                Credit = 10,
            },
            (
                delivery,
                _) =>
            {
                deliveries.Enqueue(delivery);
                return ValueTask.CompletedTask;
            });

        await Eventually.TrueAsync(() => deliveries.Count == 10, "the credit is used up");
        await Task.Delay(300);
        deliveries.Count.Should().Be(10);
        foreach (var delivery in deliveries.ToArray().Reverse())
        {
            delivery.Accept();
        }

        await Eventually.TrueAsync(() => deliveries.Count == 20, "the next messages arrived");
        await consumer.DisposeAsync();
        (await client.Management.DeleteQueueAsync(queue)).Should().Be(20);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PreSettledConsumerGetsEveryMessageOnceAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Quorum);
        var texts = Enumerable.Range(0, 500).Select(ToText).ToArray();
        await PublishAsync(client, queue, texts);
        var collector = new MessageCollector();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue)
            {
                SettleMode = AmqpSettleMode.PreSettled,
                Credit = 20,
            },
            collector.HandleAsync);

        await collector.WaitForAsync(texts.Length);
        collector.Texts.Should().Equal(texts);
        await consumer.DisposeAsync();
        (await client.Management.DeleteQueueAsync(queue)).Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task HandlersRunInParallelUpToTheLimitAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Classic);
        await PublishAsync(client, queue, Enumerable.Range(0, 40).Select(ToText).ToArray());
        var running = 0;
        var highest = 0;
        var done = 0;
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue)
            {
                Concurrency = 4,
            },
            async (
                _,
                cancellationToken) =>
            {
                var now = Interlocked.Increment(ref running);
                InterlockedMax(ref highest, now);
                await Task.Delay(20, cancellationToken);
                Interlocked.Decrement(ref running);
                Interlocked.Increment(ref done);
            });

        await Eventually.TrueAsync(() => Volatile.Read(ref done) == 40, "all messages were handled");
        highest.Should().Be(4);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ConsumerWithHigherPriorityGetsTheMessagesAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Classic);
        var low = new MessageCollector();
        var high = new MessageCollector();
        await using var first = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue)
            {
                Priority = 1,
            },
            low.HandleAsync);
        await using var second = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue)
            {
                Priority = 10,
            },
            high.HandleAsync);

        for (var i = 0; i < 20; i++)
        {
            await PublishAsync(client, queue, ToText(i));
        }

        await high.WaitForAsync(20);
        low.Texts.Should().BeEmpty();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SingleActiveConsumerReportsItsStateAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        Assert.SkipUnless(
            await BrokerVersions.IsAtLeastAsync(client, BrokerVersions.ActiveState),
            "RabbitMQ 4.0 does not report the state of a single active consumer.");
        var queue = (await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = TestClients.CreateName("single"),
                Type = AmqpQueueType.Quorum,
                IsSingleActiveConsumer = true,
            })).Name;
        var firstStates = new ConcurrentQueue<bool>();
        var secondStates = new ConcurrentQueue<bool>();
        var collector = new MessageCollector();
        var first = await client.ConsumeAsync(CreateOptions(queue, firstStates), collector.HandleAsync);
        await Eventually.TrueAsync(() => firstStates.Contains(value: true), "the first consumer is active");
        await using var second = await client.ConsumeAsync(CreateOptions(queue, secondStates), collector.HandleAsync);
        await Task.Delay(300);
        secondStates.Should().NotContain(isActive => isActive);

        await first.DisposeAsync();

        await Eventually.TrueAsync(() => secondStates.Contains(value: true), "the second consumer is active");
        firstStates.Should().Equal(true, false);
        await PublishAsync(client, queue, "to the second");
        await collector.WaitForAsync(1);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task MessageThatIsNotSettledInTimeComesBackAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        Assert.SkipUnless(
            await BrokerVersions.IsAtLeastAsync(client, BrokerVersions.ConsumerTimeout),
            "A consumer timeout that the client chooses needs RabbitMQ 4.3.");
        var queue = await DeclareAsync(client, AmqpQueueType.Quorum);
        await PublishAsync(client, queue, "slow");
        var deliveries = new ConcurrentQueue<AmqpDelivery>();
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue)
            {
                SettleMode = AmqpSettleMode.Manual,
                ConsumerTimeout = TimeSpan.FromSeconds(1),
            },
            (
                delivery,
                _) =>
            {
                deliveries.Enqueue(delivery);
                return ValueTask.CompletedTask;
            });

        await Eventually.TrueAsync(
            () => deliveries.TryPeek(out var slow) && slow.IsTimedOut,
            "the broker took the message back",
            TimeSpan.FromSeconds(30));
        deliveries.Should().ContainSingle("a consumer gets nothing more until it settles the old message");
        deliveries.Single().Accept();
        await Eventually.TrueAsync(() => deliveries.Count == 2, "the message came again");
        deliveries.Last().Accept();
        await consumer.DisposeAsync();
        (await client.Management.DeleteQueueAsync(queue)).Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task DeletedQueueStopsTheConsumerAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Classic);
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue),
            new MessageCollector().HandleAsync);

        await client.Management.DeleteQueueAsync(queue);

        await consumer.Completion.WaitAsync(TimeSpan.FromSeconds(30));
        consumer.CloseReason.Should().BeOfType<BrokerException>().Which.Condition.Should().Be("amqp:not-found");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task MissingQueueFailsAtOnceAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);

        var consume = () => client.ConsumeAsync(
            new AmqpConsumerOptions("no-such-queue"),
            new MessageCollector().HandleAsync);

        (await consume.Should().ThrowAsync<BrokerException>()).Which.Condition.Should().Be("amqp:not-found");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ClosingWaitsForTheHandlerAndGivesTheRestBackAsync()
    {
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        var queue = await DeclareAsync(client, AmqpQueueType.Quorum);
        await PublishAsync(client, queue, Enumerable.Range(0, 50).Select(ToText).ToArray());
        var started = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions(queue)
            {
                Credit = 20,
            },
            async (
                _,
                _) =>
            {
                started.TrySetResult();
                await release.Task;
            });
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var closing = consumer.DisposeAsync().AsTask();
        await Task.Delay(200);
        closing.IsCompleted.Should().BeFalse();
        release.SetResult();
        await closing;

        (await client.Management.DeleteQueueAsync(queue)).Should().Be(49);
    }

    private static AmqpConsumerOptions CreateOptions(
        string queue,
        ConcurrentQueue<bool> states) =>
        new(queue)
        {
            OnActiveChanged = (
                isActive,
                _) =>
            {
                states.Enqueue(isActive);
                return ValueTask.CompletedTask;
            },
        };

    private static string ToText(int number) => number.ToString(CultureInfo.InvariantCulture);

    private static void InterlockedMax(
        ref int target,
        int value)
    {
        var current = Volatile.Read(ref target);
        while (value > current)
        {
            current = Interlocked.CompareExchange(ref target, value, current);
        }
    }

    private static async Task PublishAsync(
        AmqpClient client,
        string queue,
        params string[] texts)
    {
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue(queue),
            });
        List<ReadOnlyMemory<byte>> bodies =
            [.. texts.Select(text => (ReadOnlyMemory<byte>)Encoding.UTF8.GetBytes(text))];
        await publisher.PublishBatchAsync(bodies);
    }

    private static async Task<string> DeclareAsync(
        AmqpClient client,
        AmqpQueueType type)
    {
        var name = TestClients.CreateName("consume");
        await client.Management.DeclareQueueAsync(
            new AmqpQueueDefinition
            {
                Name = name,
                Type = type,
            });
        return name;
    }
}
