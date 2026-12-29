using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

public sealed class PublisherLifetimeTest
{
    private const int TestTimeout = 30_000;
    private const int PublisherStoppedEvent = 407;
    private const int NotDrainedEvent = 409;
    private const string Address = "/queues/q";

    private static readonly AmqpPublisherOptions ToQueue = new()
    {
        Address = AmqpAddress.Queue("q"),
    };

    private static readonly byte[] Body = [1, 2, 3];

    [Fact(Timeout = TestTimeout)]
    public async Task LostConnectionLeavesTheOutcomeUnknownAsync()
    {
        var broker = CreateBrokerWithSilentFirstConnection(credit: 1, TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var sent = publisher.PublishAsync(Body).AsTask();
        var waiting = Enumerable.Range(10, 3)
            .Select(i => publisher.PublishAsync(
                    new[]
                    {
                        (byte)i,
                    })
                .AsTask())
            .ToArray();
        await WaitForTransfersAsync(broker, 1);

        broker.Connections.First().Transport.Broker.Close();

        var act = () => sent;
        await act.Should().ThrowAsync<PublishOutcomeUnknownException>();
        await Task.WhenAll(waiting);
        broker.Connections.Should().HaveCount(2);
        broker.Connection.Messages.Select(message => message.Encoded.Span[^1]).Should().Equal(10, 11, 12);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task UnansweredMessagesAreSentAgainInOrderAsync()
    {
        var broker = CreateBrokerWithSilentFirstConnection(credit: 3, TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(
            ToQueue with
            {
                RepublishUnconfirmed = true,
            });
        var body = new byte[1];
        var publishes = Enumerable.Range(0, 5)
            .Select(i =>
            {
                body[0] = (byte)i;
                return publisher.PublishAsync(body, TestContext.Current.CancellationToken).AsTask();
            })
            .ToArray();
        await WaitForTransfersAsync(broker, 3);

        broker.Connections.First().Transport.Broker.Close();

        await Task.WhenAll(publishes);
        broker.Connection.Messages.Select(message => message.Encoded.Span[^1]).Should().Equal(0, 1, 2, 3, 4);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task EndedSessionIsReplacedOnTheSameConnectionAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var old = broker.Connection.GetLink(Address);

        broker.Connection.EndSession(old.Channel, "amqp:internal-error");
        await Eventually.TrueAsync(
            () => broker.Connection.Links.Any(link => !ReferenceEquals(link, old)),
            "the publisher attaches again");
        await publisher.PublishAsync(Body);

        broker.Connections.Should().ContainSingle();
        broker.Connection.GetFrames(PerformativeCode.End).Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task WaitingMessagesFailWhenTheTargetIsGoneAsync()
    {
        var logger = new RecordingLogger();
        var broker = CreateBrokerWithSilentFirstConnection(credit: 1, TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient(loggerFactory: logger);
        await using var publisher = await client.CreatePublisherAsync(
            ToQueue with
            {
                RepublishUnconfirmed = true,
            });
        var sent = publisher.PublishAsync(Body).AsTask();
        var waiting = publisher.PublishAsync(Body).AsTask();
        await WaitForTransfersAsync(broker, 1);

        broker.Interceptor = RefuseLinks("amqp:not-found");
        broker.Connections.First().Transport.Broker.Close();

        var actSent = () => sent;
        var actWaiting = () => waiting;
        await actSent.Should().ThrowAsync<PublishOutcomeUnknownException>();
        (await actWaiting.Should().ThrowAsync<BrokerException>()).Which.Condition.Should().Be("amqp:not-found");
        logger.Events.Should().Contain(PublisherStoppedEvent);

        // The next call tries again.
        broker.Interceptor = null;
        await publisher.PublishAsync(Body);
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RefusedLinkFailsTheCreationAsync(bool endsSession)
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await client.ConnectAsync();
        broker.Interceptor = (
            connection,
            frame) =>
        {
            if (!endsSession
                || frame.Code != PerformativeCode.Attach)
            {
                return RefuseLinks("amqp:not-found")(connection, frame);
            }

            connection.EndSession(frame.Channel, "amqp:not-found");
            return true;
        };

        var act = () => client.CreatePublisherAsync(ToQueue);

        (await act.Should().ThrowAsync<BrokerException>()).Which.Condition.Should().Be("amqp:not-found");
        broker.Interceptor = null;
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        await publisher.PublishAsync(Body);
        broker.Connections.Should().ContainSingle();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task CallerCanStopWaitingAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            AcceptsMessages = false,
        };
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        using var cancellation = new CancellationTokenSource();
        var canceled = publisher.PublishAsync(Body, cancellation.Token).AsTask();
        var other = publisher.PublishAsync(Body).AsTask();
        await WaitForTransfersAsync(broker, 2);

        await cancellation.CancelAsync();
        var act = () => canceled;
        await act.Should().ThrowAsync<OperationCanceledException>();
        broker.Connection.Settle(broker.Connection.GetLink(Address), 0, 1, PerformativeCode.Accepted);

        await other;
        var early = () => publisher.PublishAsync(Body, cancellation.Token).AsTask();
        await early.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task DisposeWaitsForTheAnswersAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            AcceptsMessages = false,
        };
        await using var client = broker.CreateClient();
        var publisher = await client.CreatePublisherAsync(ToQueue);
        var publish = publisher.PublishAsync(Body).AsTask();
        await WaitForTransfersAsync(broker, 1);
        var link = broker.Connection.GetLink(Address);

        var disposals = Enumerable.Range(0, 4).Select(_ => publisher.DisposeAsync().AsTask()).ToArray();
        await client.Management.DeleteQueueAsync("barrier");
        broker.Connection.GetFrames(PerformativeCode.Detach).Should().BeEmpty();
        broker.Connection.Settle(link, 0, 0, PerformativeCode.Accepted);

        await publish;
        await Task.WhenAll(disposals);
        await publisher.Completion;
        publisher.CloseReason.Should().BeOfType<ConnectionClosedException>().Which.IsClientInitiated.Should().BeTrue();
        broker.Connection.Frames.Where(frame => frame.Channel == link.Channel)
            .Select(frame => frame.Code)
            .TakeLast(3)
            .Should()
            .Equal(PerformativeCode.Transfer, PerformativeCode.Detach, PerformativeCode.End);
        var late = () => publisher.PublishAsync(Body).AsTask();
        var lateBatch = () => publisher.PublishBatchAsync([new ReadOnlyMemory<byte>(Body)]).AsTask();
        await late.Should().ThrowAsync<ObjectDisposedException>();
        await lateBatch.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task DisposeStopsWaitingAfterTheTimeoutAsync()
    {
        var logger = new RecordingLogger();
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            AcceptsMessages = false,
            LinkCredit = 1,
            RefillsCredit = false,
        };
        await using var client = broker.CreateClient(
            options => options with
            {
                CloseTimeout = TimeSpan.FromMilliseconds(50),
            },
            loggerFactory: logger);
        var publisher = await client.CreatePublisherAsync(ToQueue);
        var sent = publisher.PublishAsync(Body).AsTask();
        var waiting = publisher.PublishAsync(Body).AsTask();
        await WaitForTransfersAsync(broker, 1);

        await publisher.DisposeAsync();

        var actSent = () => sent;
        var actWaiting = () => waiting;
        await actSent.Should().ThrowAsync<PublishOutcomeUnknownException>();
        (await actWaiting.Should().ThrowAsync<ConnectionClosedException>()).Which.IsClientInitiated.Should().BeTrue();
        logger.Events.Should().Contain(NotDrainedEvent);
    }

    /// <summary>Creates a broker that takes the messages of its first connection and never answers them.</summary>
    private static FakeBroker CreateBrokerWithSilentFirstConnection(
        uint credit,
        CancellationToken cancellationToken)
    {
        var broker = new FakeBroker(cancellationToken)
        {
            LinkCredit = credit,
        };
        broker.Interceptor = (
                connection,
                frame) =>
            frame.Code == PerformativeCode.Transfer && ReferenceEquals(connection, broker.Connections.First());
        return broker;
    }

    private static Func<BrokerConnection, BrokerFrame, bool> RefuseLinks(string condition) =>
        (
            connection,
            frame) =>
        {
            if (frame.Code != PerformativeCode.Attach)
            {
                return false;
            }

            connection.Refuse(frame, condition);
            return true;
        };

    private static Task WaitForTransfersAsync(
        FakeBroker broker,
        int count) =>
        Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Transfer).Count == count,
            "the broker gets the messages");
}
