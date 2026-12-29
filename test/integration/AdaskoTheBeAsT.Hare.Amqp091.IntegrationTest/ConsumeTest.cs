using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest;

public sealed class ConsumeTest
{
    private const int TestTimeout = 120_000;
    private const string QueueKey = "queue";

    private readonly BrokerFixture _fixture;

    public ConsumeTest(BrokerFixture fixture)
    {
        _fixture = fixture;
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(Amqp091AcknowledgeMode.OnSuccess)]
    [InlineData(Amqp091AcknowledgeMode.None)]
    public async Task EveryMessageArrivesOnceAndLeavesTheQueueAsync(Amqp091AcknowledgeMode mode)
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);
        var texts = await PublishAsync(channel, queue, 5000);
        var collector = new MessageCollector();

        var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
                AcknowledgeMode = mode,
            },
            collector.HandleAsync,
            testToken);
        await collector.WaitForAsync(texts.Length);
        await consumer.DisposeAsync();

        collector.Texts.Should().Equal(texts);
        consumer.CloseReason.Should().BeNull();
        await WaitForCountAsync(channel, queue, 0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RequeuedMessageComesBackAndRejectedOneIsDeadLetteredAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var dead = await DeclareAsync(channel);
        var queue = await DeclareAsync(channel, CreateDeadLetterArguments(dead));
        var seen = new ConcurrentQueue<bool>();
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
                AcknowledgeMode = Amqp091AcknowledgeMode.Manual,
            },
            (
                delivery,
                _) =>
            {
                seen.Enqueue(delivery.Redelivered);
                delivery.Nack(requeue: !delivery.Redelivered);
                return ValueTask.CompletedTask;
            },
            testToken);

        await PublishAsync(channel, queue, 1);

        await WaitForCountAsync(channel, dead, 1);
        seen.Should().Equal(false, true);
        var result = await channel.GetAsync(dead, noAck: true, testToken);
        var death = result!.Properties.Headers!["x-death"].AsList()[0].AsMap();
        death[QueueKey].AsString().Should().Be(queue);
        death["reason"].AsString().Should().Be("rejected");
        death["count"].AsInt64().Should().Be(1);
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(Amqp091HandlerErrorAction.Requeue, 3)]
    [InlineData(Amqp091HandlerErrorAction.Discard, 1)]
    public async Task HandlerErrorFollowsTheOptionAsync(
        Amqp091HandlerErrorAction action,
        int expectedAttempts)
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);
        var attempts = 0;
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
                Prefetch = 1,
                OnHandlerError = action,
            },
            (
                _,
                _) =>
            {
                var attempt = Interlocked.Increment(ref attempts);
                if (attempt < expectedAttempts
                    || action == Amqp091HandlerErrorAction.Discard)
                {
                    throw new InvalidOperationException("The handler of the test fails.");
                }

                return ValueTask.CompletedTask;
            },
            testToken);

        await PublishAsync(channel, queue, 1);

        await Eventually.TrueAsync(() => Volatile.Read(ref attempts) == expectedAttempts, "the attempts were made");
        await consumer.DisposeAsync();
        await WaitForCountAsync(channel, queue, 0);
        attempts.Should().Be(expectedAttempts);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PropertiesSurviveTheRoundTripAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);
        var properties = new Amqp091Properties
        {
            ContentType = "text/plain",
            ContentEncoding = "utf-8",
            Headers = new AmqpMap
            {
                ["text"] = "value",
                ["number"] = 42L,
                ["list"] = AmqpValue.FromList(1, "two"),
            },
            Persistent = true,
            Priority = 4,
            CorrelationId = "correlation",
            ReplyTo = "reply",
            TimeToLive = TimeSpan.FromMinutes(5),
            MessageId = "message",
            Timestamp = DateTimeOffset.FromUnixTimeSeconds(1_700_000_000),
            Type = "type",
            UserId = "hare",
            AppId = "application",
        };

        await channel.PublishAsync(
            string.Empty,
            queue,
            TestClients.Encode("text"),
            properties,
            cancellationToken: testToken);

        var received = (await channel.GetAsync(queue, noAck: true, testToken))!.Properties;
        received.Should().BeEquivalentTo(properties, static options => options.Excluding(static p => p.Headers));
        received.Headers!["text"].AsString().Should().Be("value");
        received.Headers["number"].AsInt64().Should().Be(42);
        received.Headers["list"].AsList().Should().Equal(1, "two");
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(1, 1, 1)]
    [InlineData(5, 20, 5)]
    [InlineData(20, 5, 5)]
    public async Task HandlersRunUpToTheSmallerLimitAsync(
        int prefetch,
        int concurrency,
        int expected)
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);
        await PublishAsync(channel, queue, 50);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var running = 0;
        var highest = 0;
        var handled = 0;
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
                Prefetch = (ushort)prefetch,
                Concurrency = concurrency,
            },
            async (
                _,
                _) =>
            {
                InterlockedMax(ref highest, Interlocked.Increment(ref running));
                await release.Task;
                Interlocked.Decrement(ref running);
                Interlocked.Increment(ref handled);
            },
            testToken);

        await Eventually.TrueAsync(() => Volatile.Read(ref running) == expected, "the handlers are running");

        // Gives a handler that must not start the time to start.
        await Task.Delay(300, testToken);
        release.SetResult();
        await Eventually.TrueAsync(() => Volatile.Read(ref handled) == 50, "all messages were handled");
        highest.Should().Be(expected);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ClosingAConsumerReturnsWhatWasNotHandledAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);
        await PublishAsync(channel, queue, 200);
        var handled = 0;
        var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
                Prefetch = 50,
                Concurrency = 4,
            },
            async (
                _,
                _) =>
            {
                await Task.Delay(20, CancellationToken.None);
                Interlocked.Increment(ref handled);
            },
            testToken);
        await Eventually.TrueAsync(() => Volatile.Read(ref handled) >= 20, "some messages were handled");

        await consumer.DisposeAsync();

        var done = Volatile.Read(ref handled);
        done.Should().BeLessThan(200);
        await WaitForCountAsync(channel, queue, 200 - done);
        handled.Should().Be(done);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task GetReadsOneMessageAtATimeAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var queue = await DeclareAsync(channel);

        (await channel.GetAsync(queue, cancellationToken: testToken)).Should().BeNull();
        await PublishAsync(channel, queue, 2);
        var first = await channel.GetAsync(queue, cancellationToken: testToken);
        var second = await channel.GetAsync(queue, cancellationToken: testToken);

        first!.MessageCount.Should().Be(1);
        first.Redelivered.Should().BeFalse();
        second!.MessageCount.Should().Be(0);
        channel.Ack(first.DeliveryTag);
        await channel.RecoverAsync(testToken);
        var again = await channel.GetAsync(queue, cancellationToken: testToken);
        again!.Redelivered.Should().BeTrue();
        again.Body.Span.SequenceEqual(second.Body.Span).Should().BeTrue();
        channel.Ack(again.DeliveryTag);
        (await channel.QueueDeleteAsync(queue, cancellationToken: testToken)).Should().Be(0);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task QuorumQueueDeadLettersAfterTheDeliveryLimitAsync()
    {
        var testToken = TestContext.Current.CancellationToken;
        await using var client = TestClients.Create(_fixture.Broker.AmqpEndpoint);
        var connection = await client.GetConnectionAsync(testToken);
        await using var channel = await connection.OpenChannelAsync(cancellationToken: testToken);
        var dead = await DeclareAsync(channel);
        var queue = TestClients.CreateName("quorum");
        var arguments = CreateDeadLetterArguments(dead);
        arguments["x-queue-type"] = "quorum";
        arguments["x-delivery-limit"] = 2;
        await channel.QueueDeclareAsync(queue, arguments: arguments, cancellationToken: testToken);
        var counts = new ConcurrentQueue<long>();
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = queue,
                AcknowledgeMode = Amqp091AcknowledgeMode.Manual,
            },
            (
                delivery,
                _) =>
            {
                counts.Enqueue(
                    delivery.Properties.Headers is { } headers && headers.TryGetValue("x-delivery-count", out var count)
                        ? count.AsInt64()
                        : 0);
                delivery.Reject(requeue: true);
                return ValueTask.CompletedTask;
            },
            testToken);

        await PublishAsync(channel, queue, 1);

        await WaitForCountAsync(channel, dead, 1);
        counts.Should().Equal(0, 1, 2);
        var result = await channel.GetAsync(dead, noAck: true, testToken);
        result!.Properties.Headers!["x-death"].AsList()[0].AsMap()["reason"].AsString().Should().Be("delivery_limit");
        await channel.QueueDeleteAsync(queue, cancellationToken: testToken);
    }

    private static AmqpMap CreateDeadLetterArguments(string queue) =>
        new()
        {
            ["x-dead-letter-exchange"] = string.Empty,
            ["x-dead-letter-routing-key"] = queue,
        };

    private static async Task<string> DeclareAsync(
        Amqp091Channel channel,
        AmqpMap? arguments = null)
    {
        var queue = TestClients.CreateName("consume");
        await channel.QueueDeclareAsync(
            queue,
            exclusive: true,
            arguments: arguments,
            cancellationToken: TestContext.Current.CancellationToken);
        return queue;
    }

    private static async Task<string[]> PublishAsync(
        Amqp091Channel channel,
        string queue,
        int count)
    {
        var texts = Enumerable.Range(0, count).Select(static i => i.ToString(CultureInfo.InvariantCulture)).ToArray();
        await channel.PublishAsync(
            texts.Select(text => new Amqp091OutgoingMessage(string.Empty, queue, TestClients.Encode(text))).ToArray(),
            TestContext.Current.CancellationToken);
        return texts;
    }

    private static async Task WaitForCountAsync(
        Amqp091Channel channel,
        string queue,
        long expected)
    {
        long count = -1;
        for (var i = 0; i < 100 && count != expected; i++)
        {
            count = (await channel.QueueDeclarePassiveAsync(queue, TestContext.Current.CancellationToken)).MessageCount;
            await Task.Delay(20, TestContext.Current.CancellationToken);
        }

        count.Should().Be(expected);
    }

    private static void InterlockedMax(
        ref int target,
        int value)
    {
        int current;
        do
        {
            current = Volatile.Read(ref target);
        }
        while (current < value
                 && Interlocked.CompareExchange(ref target, value, current) != current);
    }
}
