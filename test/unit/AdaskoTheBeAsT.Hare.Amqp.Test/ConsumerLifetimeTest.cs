using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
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

public sealed class ConsumerLifetimeTest
{
    private const int TestTimeout = 30_000;
    private const int IgnoredCancellationEvent = 404;
    private const int ConsumerStoppedEvent = 405;
    private const string Address = "/queues/q";

    private static readonly AmqpConsumerOptions FromQueue = new("q");
    private static readonly byte[] Body = [1, 2, 3];

    [Fact(Timeout = TestTimeout)]
    public async Task CloseWaitsForTheHandlerAndReleasesTheRestAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var started = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        var consumer = await client.ConsumeAsync(
            FromQueue,
            async (
                _,
                _) =>
            {
                started.TrySetResult();
                await release.Task;
            });
        var link = broker.Connection.GetLink(Address);
        for (var i = 0; i < 3; i++)
        {
            broker.Connection.Deliver(link, new AmqpMessage(Body));
        }

        await started.Task;
        var disposals = Enumerable.Range(0, 4).Select(_ => consumer.DisposeAsync().AsTask()).ToArray();
        await WaitForReleasedAsync(broker, 1, 2);

        // This message was on its way when the consumer stopped.
        broker.Connection.Deliver(link, new AmqpMessage(Body));
        await WaitForReleasedAsync(broker, 1, 2, 3);
        broker.Connection.GetFrames(PerformativeCode.Detach).Should().BeEmpty();
        release.SetResult();
        await Task.WhenAll(disposals);

        var frames = broker.Connection.Frames.Where(frame => frame.Channel == link.Channel).ToArray();
        frames.Last(frame => frame.Code == PerformativeCode.Flow)[6].AsInt64().Should().Be(0);
        var dispositions = frames.Where(frame => frame.Code == PerformativeCode.Disposition).ToArray();
        GetOutcome(dispositions[^1]).Should().Be(PerformativeCode.Accepted);
        GetSettled(dispositions[^1]).Should().Equal(0);
        dispositions[..^1].Should().OnlyContain(frame => GetOutcome(frame) == PerformativeCode.Released);
        frames.TakeLast(3)
            .Select(frame => frame.Code)
            .Should()
            .Equal(PerformativeCode.Disposition, PerformativeCode.Detach, PerformativeCode.End);
        consumer.Completion.IsCompletedSuccessfully.Should().BeTrue();
        consumer.CloseReason.Should().BeOfType<ConnectionClosedException>().Which.IsClientInitiated.Should().BeTrue();
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SlowHandlerIsCanceledAsync(bool observesToken)
    {
        var logger = new RecordingLogger();
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient(
            options => options with
            {
                CloseTimeout = TimeSpan.FromMilliseconds(100),
            },
            loggerFactory: logger);
        var started = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        var consumer = await client.ConsumeAsync(
            FromQueue,
            async (
                _,
                cancellationToken) =>
            {
                started.TrySetResult();
                await release.Task.WaitAsync(observesToken ? cancellationToken : CancellationToken.None);
            });
        broker.Connection.Deliver(broker.Connection.GetLink(Address), new AmqpMessage(Body));
        await started.Task;

        await consumer.DisposeAsync();

        logger.Events.Contains(IgnoredCancellationEvent).Should().Be(!observesToken);
        var dispositions = broker.Connection.GetFrames(PerformativeCode.Disposition);
        dispositions.Select(GetOutcome).Should().Equal(observesToken ? [PerformativeCode.Released] : []);
        release.TrySetResult();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task LostConnectionDropsTheQueuedMessagesAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        var handled = new ConcurrentQueue<byte>();
        var release = new TaskCompletionSource();
        await using var consumer = await client.ConsumeAsync(
            FromQueue,
            async (
                delivery,
                _) =>
            {
                handled.Enqueue(delivery.Body.Span[0]);
                await release.Task;
            });
        for (byte i = 0; i < 3; i++)
        {
            broker.Connection.Deliver(
                broker.Connection.GetLink(Address),
                new AmqpMessage(
                    new[]
                    {
                        i,
                    }));
        }

        await Eventually.TrueAsync(() => !handled.IsEmpty, "the first handler starts");
        broker.Connection.Transport.Broker.Close();
        await Eventually.TrueAsync(
            () => broker.Connections.Count == 2 && broker.Connection.Links.Count == 1,
            "the consumer attaches to a new connection");
        broker.Connection.Deliver(
            broker.Connection.GetLink(Address),
            new AmqpMessage(
                new byte[]
                {
                    9,
                }));

        // The old handler still runs, and only one may run at a time.
        await client.Management.DeleteQueueAsync("barrier");
        handled.Should().ContainSingle();
        release.SetResult();
        await WaitForDispositionsAsync(broker, 1);

        handled.Should().Equal(0, 9);
        broker.Connection.GetFrames(PerformativeCode.Disposition).Should().ContainSingle();
        broker.Connections.First().GetFrames(PerformativeCode.Disposition).Should().BeEmpty();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task DetachedConsumerAttachesAgainUntilTheQueueIsGoneAsync()
    {
        var logger = new RecordingLogger();
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient(loggerFactory: logger);
        await using var consumer = await client.ConsumeAsync(
            FromQueue,
            (
                _,
                _) => ValueTask.CompletedTask);
        var old = broker.Connection.GetLink(Address);

        broker.Connection.Detach(old.Channel, old.Handle, "amqp:resource-deleted");
        await Eventually.TrueAsync(
            () => broker.Connection.Links.Count == 1 && !ReferenceEquals(broker.Connection.Links.Single(), old),
            "the consumer attaches again");
        consumer.CloseReason.Should().BeNull();
        var link = broker.Connection.GetLink(Address);
        broker.Connection.Deliver(link, new AmqpMessage(Body));
        await WaitForDispositionsAsync(broker, 1);

        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (frame.Code != PerformativeCode.Attach)
            {
                return false;
            }

            connection.EndSession(frame.Channel, "amqp:not-found");
            return true;
        };
        broker.Connection.EndSession(link.Channel, "amqp:resource-deleted");

        await consumer.Completion;
        consumer.CloseReason.Should().BeOfType<BrokerException>().Which.Condition.Should().Be("amqp:not-found");
        logger.Events.Should().Contain(ConsumerStoppedEvent);
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task MissingQueueFailsTheStartAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                connection,
                frame) =>
            {
                if (frame.Code != PerformativeCode.Attach)
                {
                    return false;
                }

                connection.Refuse(frame, "amqp:not-found");
                return true;
            },
        };
        await using var client = broker.CreateClient();

        var act = () => client.ConsumeAsync(
            FromQueue,
            (
                _,
                _) => ValueTask.CompletedTask);

        (await act.Should().ThrowAsync<BrokerException>()).Which.Condition.Should().Be("amqp:not-found");
        broker.Connection.GetFrames(PerformativeCode.Attach).Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task AttachCarriesTheSettingsAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                Priority = 5,
                ConsumerTimeout = TimeSpan.FromSeconds(90),
                StreamOffset = AmqpStreamOffset.First,
                StreamFilter = ["a", "b"],
                MatchUnfiltered = true,
                PropertiesFilter = new AmqpMap
                {
                    ["subject"] = "news",
                },
                ApplicationPropertiesFilter = new AmqpMap
                {
                    ["region"] = "eu",
                },
            },
            (
                _,
                _) => ValueTask.CompletedTask);

        var link = broker.Connection.GetLink(Address);
        link.Properties!["rabbitmq:priority"].AsInt64().Should().Be(5);
        link.Properties["rabbitmq:consumer-timeout"].AsInt64().Should().Be(90_000);
        GetFilter(link, "rabbitmq:stream-offset-spec").AsString().Should().Be("first");
        GetFilter(link, "rabbitmq:stream-filter").AsList().Select(value => value.AsString()).Should().Equal("a", "b");
        GetFilter(link, "rabbitmq:stream-match-unfiltered").AsBoolean().Should().BeTrue();
        GetFilter(link, "amqp:properties-filter").AsMap()["subject"].AsString().Should().Be("news");
        GetFilter(link, "amqp:application-properties-filter").AsMap()["region"].AsString().Should().Be("eu");
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData("4.0.9", false)]
    [InlineData("4.1.0", false)]
    [InlineData("4.2.0", true)]
    public async Task SqlFilterNeedsANewBrokerAsync(
        string version,
        bool isSupported)
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Version = version,
        };
        await using var client = broker.CreateClient();
        var start = () => client.ConsumeAsync(
            FromQueue with
            {
                SqlFilter = "region = 'eu'",
            },
            (
                _,
                _) => ValueTask.CompletedTask);

        if (isSupported)
        {
            await using var consumer = await start();
            broker.Connection.GetLink(Address).Filter!["sql-filter"]
                .AsDescribed()
                .Value.AsString()
                .Should()
                .Be("region = 'eu'");
            return;
        }

        (await start.Should().ThrowAsync<BrokerException>()).Which.Condition.Should().Be("amqp:not-implemented");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task FilterThatIsMissingInTheReplyFailsTheStartAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            Interceptor = (
                connection,
                frame) =>
            {
                if (frame.Code != PerformativeCode.Attach)
                {
                    return false;
                }

                connection.Send(
                    frame.Channel,
                    PerformativeCode.Attach,
                    frame[0],
                    frame[1],
                    false,
                    frame[3],
                    frame[4],
                    BrokerFrame.Describe(PerformativeCode.Source, Address),
                    frame[6],
                    AmqpValue.Null,
                    AmqpValue.Null,
                    0u);
                return true;
            },
        };
        await using var client = broker.CreateClient();

        var act = () => client.ConsumeAsync(
            FromQueue with
            {
                StreamFilter = ["a"],
            },
            (
                _,
                _) => ValueTask.CompletedTask);

        (await act.Should().ThrowAsync<BrokerException>()).Which.Condition.Should().Be("amqp:not-implemented");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task StreamConsumerGoesOnAfterTheLastMessageAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            FromQueue with
            {
                StreamOffset = AmqpStreamOffset.FromOffset(7),
            },
            (
                _,
                _) => ValueTask.CompletedTask);
        var link = broker.Connection.GetLink(Address);
        GetFilter(link, "rabbitmq:stream-offset-spec").AsInt64().Should().Be(7);
        foreach (var offset in new[]
                 {
                     40L,
                     41L,
                 })
        {
            broker.Connection.Deliver(
                link,
                new AmqpMessage(Body)
                {
                    MessageAnnotations = new AmqpMap
                    {
                        ["x-stream-offset"] = offset,
                    },
                });
        }

        await Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Disposition).Any(frame => frame[2].AsInt64() == 1),
            "both messages are settled");
        broker.Connection.EndSession(link.Channel, "amqp:internal-error");

        await Eventually.TrueAsync(() => broker.Connection.Links.Count == 1, "the consumer attaches again");
        GetFilter(broker.Connection.GetLink(Address), "rabbitmq:stream-offset-spec").AsInt64().Should().Be(42);
    }

    private static AmqpValue GetFilter(
        BrokerLink link,
        string name) =>
        link.Filter![name].AsDescribed().Value;

    private static ulong GetOutcome(BrokerFrame disposition) => disposition[4].AsDescribed().Descriptor.AsUInt64();

    /// <summary>
    /// Gets the messages of one frame. How many messages share a frame depends on how fast the client writes.
    /// </summary>
    private static IEnumerable<long> GetSettled(BrokerFrame disposition)
    {
        var first = disposition[1].AsInt64();
        var last = disposition[2].IsNull ? first : disposition[2].AsInt64();
        for (var id = first; id <= last; id++)
        {
            yield return id;
        }
    }

    private static Task WaitForReleasedAsync(
        FakeBroker broker,
        params long[] expected) =>
        Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Disposition)
                .Where(frame => GetOutcome(frame) == PerformativeCode.Released)
                .SelectMany(GetSettled)
                .SequenceEqual(expected),
            "the client releases the messages");

    private static Task WaitForDispositionsAsync(
        FakeBroker broker,
        int count) =>
        Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Disposition).Count >= count,
            "the client settles the messages");
}
