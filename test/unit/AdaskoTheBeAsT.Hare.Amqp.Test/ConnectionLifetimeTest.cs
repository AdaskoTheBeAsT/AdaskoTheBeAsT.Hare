using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

public sealed class ConnectionLifetimeTest
{
    private const int TestTimeout = 30_000;
    private const int EndNotAnsweredEvent = 408;

    private static readonly AmqpPublisherOptions ToExchange = new()
    {
        Address = AmqpAddress.Exchange("events"),
    };

    private static readonly byte[] Body = [1, 2, 3];

    [Fact(Timeout = TestTimeout)]
    public async Task EverythingComesBackOnANewConnectionAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient(options => options with
        {
            Topology = async (
                    management,
                    cancellationToken) =>
                await management.DeclareQueueAsync(
                    new AmqpQueueDefinition
                    {
                        Name = "orders",
                    },
                    cancellationToken),
        });
        var handled = new ConcurrentQueue<byte>();
        await using var publisher = await client.CreatePublisherAsync(ToExchange);
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("orders"),
            (
                delivery,
                _) =>
            {
                handled.Enqueue(delivery.Body.Span[0]);
                return ValueTask.CompletedTask;
            });

        for (byte i = 1; i <= 3; i++)
        {
            var number = i;
            await Eventually.TrueAsync(
                () => broker.Connections.Count == number
                      && broker.Connection.Links.Any(link => string.Equals(
                          link.Address,
                          "/queues/orders",
                          StringComparison.Ordinal)),
                "the consumer is attached");
            await publisher.PublishAsync(Body);
            broker.Connection.Deliver(
                broker.Connection.GetLink("/queues/orders"),
                new AmqpMessage(
                    new[]
                    {
                        number,
                    }));
            await Eventually.TrueAsync(() => handled.Count == number, "the message is handled");

            // The queue exists before anything uses it.
            var addresses = broker.Connection.GetFrames(PerformativeCode.Attach)
                .Select(frame => frame[frame[2].AsBoolean() ? 5 : 6].AsDescribed().Value.AsList()[0].AsString())
                .ToArray();
            addresses.Take(2).Should().Equal("/management", "/management");
            addresses.Skip(2).Should().BeEquivalentTo("/exchanges/events", "/queues/orders");
            broker.Connection.Transport.Broker.Close();
        }

        handled.Should().Equal(1, 2, 3);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task CloseOfTheBrokerIsAnsweredAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var connection = await client.GetConnectionAsync();
        var first = broker.Connection;

        first.Send(0, PerformativeCode.Close, BrokerFrame.Error("amqp:connection:forced", "shutdown"));
        first.Transport.Broker.Close();

        await connection.Completion;
        connection.IsOpen.Should().BeFalse();
        var reason = connection.CloseReason.Should().BeOfType<BrokerException>().Which;
        reason.Condition.Should().Be("amqp:connection:forced");
        reason.IsTransient.Should().BeTrue();
        await Eventually.TrueAsync(() => first.Frames.Last().Code == PerformativeCode.Close, "the client answers");
        await client.Management.DeleteQueueAsync("q");
        broker.Connections.Should().HaveCount(2);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task DisposeEndsEverythingInOrderAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        var client = broker.CreateClient();
        var publisher = await client.CreatePublisherAsync(ToExchange);
        var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("q"),
            (
                _,
                _) => ValueTask.CompletedTask);
        await publisher.PublishAsync(Body);

        await Task.WhenAll(
            Enumerable.Range(0, 8)
                .Select(_ => Task.Run(
                    async () => await client.DisposeAsync(),
                    TestContext.Current.CancellationToken)));
        await client.DisposeAsync();
        await broker.Transports.BrokerCompletion;

        broker.Transports.OpenCount.Should().Be(0);
        publisher.Completion.IsCompleted.Should().BeTrue();
        consumer.Completion.IsCompleted.Should().BeTrue();
        broker.Connection.Frames.Last().Code.Should().Be(PerformativeCode.Close);
        broker.Connection.GetFrames(PerformativeCode.Close).Should().ContainSingle();
        broker.Connection.GetFrames(PerformativeCode.End).Should().HaveCount(2);
        var connect = () => client.ConnectAsync();
        var publish = () => client.CreatePublisherAsync(ToExchange);
        await connect.Should().ThrowAsync<ObjectDisposedException>();
        await publish.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task DisposeDoesNotWaitForeverForASilentBrokerAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                _,
                frame) => frame.Code is PerformativeCode.End or PerformativeCode.Close,
        };
        var client = broker.CreateClient(options => options with
        {
            CloseTimeout = TimeSpan.FromMilliseconds(50),
        });
        await client.CreatePublisherAsync(ToExchange);

        await client.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
        broker.Connection.GetFrames(PerformativeCode.Close).Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task CredentialsProviderThatHangsDoesNotBlockDisposeAsync()
    {
        var provider = new HangingCredentialsProvider();
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        var client = broker.CreateClient(options => options with
        {
            Credentials = provider,
        });
        var connecting = client.ConnectAsync();
        await provider.Asked;

        await client.DisposeAsync();

        broker.Connections.Should().BeEmpty();
        await FluentActions.Awaiting(() => connecting).Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task TopologyThatHangsDoesNotBlockDisposeAsync()
    {
        var started = new TaskCompletionSource();
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        var client = broker.CreateClient(options => options with
        {
            Topology = async (
                _,
                _) =>
            {
                started.SetResult();
                await new TaskCompletionSource().Task;
            },
        });
        var connecting = client.ConnectAsync();
        await started.Task;

        await client.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
        await FluentActions.Awaiting(() => connecting).Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ChannelIsReusedOnlyAfterTheBrokerEndedItAsync()
    {
        var logger = new RecordingLogger();
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                _,
                frame) => frame.Code == PerformativeCode.End,
        };
        await using var client = broker.CreateClient(
            options => options with
            {
                CloseTimeout = TimeSpan.FromMilliseconds(50),
            },
            loggerFactory: logger);
        var first = await client.CreatePublisherAsync(ToExchange);
        await first.DisposeAsync();
        logger.Events.Should().Contain(EndNotAnsweredEvent);

        await using var second = await client.CreatePublisherAsync(ToExchange);
        broker.Interceptor = null;
        broker.Connection.RemoveSession(0);
        broker.Connection.Send(0, PerformativeCode.End);
        await client.Management.DeleteQueueAsync("barrier");
        await using var third = await client.CreatePublisherAsync(ToExchange);
        await third.PublishAsync(Body);

        // The third begin is the management session, which may start before or after the late end.
        var channels = broker.Connection.GetFrames(PerformativeCode.Begin).Select(frame => frame.Channel).ToArray();
        channels[..2].Should().Equal(0, 1);
        channels[2..].Should().BeSubsetOf([0, 2]);
        channels[2..].Should().OnlyHaveUniqueItems();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task ManyCallersShareOneConnectionAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();

        var connections = await Task.WhenAll(
            Enumerable.Range(0, 20).Select(_ => client.GetConnectionAsync(CancellationToken.None).AsTask()));

        connections.Distinct().Should().ContainSingle();
        broker.Connections.Should().ContainSingle();
    }
}
