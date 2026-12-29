using System;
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

public sealed class PublishOutcomeTest
{
    private const int TestTimeout = 30_000;
    private const string Address = "/queues/q";

    private static readonly AmqpPublisherOptions ToQueue = new()
    {
        Address = AmqpAddress.Queue("q"),
    };

    private static readonly byte[] Body = [1, 2, 3];

    [Fact(Timeout = TestTimeout)]
    public async Task AcceptedMessageCompletesTheCallAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);

        await publisher.PublishAsync(Body);
        await publisher.PublishAsync(
            new AmqpMessage(Body)
            {
                Properties = new AmqpProperties
                {
                    Subject = "news",
                },
            });

        var messages = broker.Connection.Messages.ToArray();
        messages[0].Encoded.ToArray().Should().Equal(0x00, 0x53, 0x75, 0xa0, 3, 1, 2, 3);
        var second = AmqpMessageView.Parse(messages[1].Encoded);
        second.GetProperties()!.Subject.Should().Be("news");
        second.Body.ToArray().Should().Equal(Body);
        messages.Select(message => message.DeliveryId).Should().Equal(0u, 1u);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task PublisherWithoutAnAddressAttachesWithoutATargetAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(new AmqpPublisherOptions());

        await publisher.PublishAsync(
            new AmqpMessage(Body)
            {
                Properties = new AmqpProperties
                {
                    To = Address,
                },
            });

        var message = broker.Connection.Messages.Single();
        message.Link.Address.Should().BeNull();
        AmqpMessageView.Parse(message.Encoded).GetProperties()!.To.Should().Be(Address);
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(PerformativeCode.Released, AmqpOutcome.Released)]
    [InlineData(PerformativeCode.Modified, AmqpOutcome.Modified)]
    [InlineData(PerformativeCode.Rejected, AmqpOutcome.Rejected)]
    public async Task OtherOutcomeFailsTheCallAsync(
        ulong code,
        AmqpOutcome expected)
    {
        var broker = CreateSilentBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var publish = publisher.PublishAsync(Body).AsTask();
        await WaitForMessagesAsync(broker, 1);

        broker.Connection.Settle(broker.Connection.GetLink(Address), 0, last: null, code);

        var act = () => publish;
        var exception = (await act.Should().ThrowAsync<AmqpPublishRejectedException>()).Which;
        exception.Outcome.Should().Be(expected);
        exception.Condition.Should().BeNull();
        exception.Queue.Should().BeNull();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RejectionTellsTheQueueAndTheReasonAsync()
    {
        var broker = CreateSilentBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var publish = publisher.PublishAsync(Body).AsTask();
        await WaitForMessagesAsync(broker, 1);
        var details = new AmqpMap
        {
            ["queue"] = "q",
            ["reason"] = AmqpValue.FromSymbol("maxlen"),
        };

        broker.Connection.Settle(
            broker.Connection.GetLink(Address),
            0,
            last: null,
            PerformativeCode.Rejected,
            BrokerFrame.Error("amqp:resource-limit-exceeded", "full", details));

        var act = () => publish;
        var exception = (await act.Should().ThrowAsync<AmqpPublishRejectedException>()).Which;
        exception.Condition.Should().Be("amqp:resource-limit-exceeded");
        exception.Queue.Should().Be("q");
        exception.Reason.Should().Be("maxlen");
        exception.Message.Should().Contain("full");
    }

    [Fact(Timeout = TestTimeout)]
    public async Task DispositionCoversARangeAsync()
    {
        var broker = CreateSilentBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var publishes = Enumerable.Range(0, 200).Select(_ => publisher.PublishAsync(Body).AsTask()).ToArray();
        await WaitForMessagesAsync(broker, publishes.Length);
        var link = broker.Connection.GetLink(Address);

        broker.Connection.Settle(link, 1, 150, PerformativeCode.Accepted);
        await Task.WhenAll(publishes[1..151]);
        publishes[0].IsCompleted.Should().BeFalse();
        publishes[151].IsCompleted.Should().BeFalse();

        // The range starts with answered messages and ends after the last message.
        broker.Connection.Settle(link, 100, 5_000, PerformativeCode.Released);
        var late = () => Task.WhenAll(publishes[151..]);
        await late.Should().ThrowAsync<AmqpPublishRejectedException>();
        publishes[151..].Should().OnlyContain(publish => publish.IsFaulted);
        publishes[0].IsCompleted.Should().BeFalse();

        broker.Connection.Settle(link, 0, last: null, PerformativeCode.Accepted);
        await publishes[0];
    }

    [Fact(Timeout = TestTimeout)]
    public async Task UnsettledOutcomeIsSettledByTheClientAsync()
    {
        var broker = CreateSilentBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var publish = publisher.PublishAsync(Body).AsTask();
        await WaitForMessagesAsync(broker, 1);
        var link = broker.Connection.GetLink(Address);

        // A state without an outcome changes nothing.
        broker.Connection.Send(link.Channel, PerformativeCode.Disposition, true, 0u, 0u, false, AmqpValue.Null);
        broker.Connection.Send(
            link.Channel,
            PerformativeCode.Disposition,
            true,
            0u,
            0u,
            false,
            BrokerFrame.Describe(PerformativeCode.Accepted));

        await publish;
        await Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Disposition).Count > 0,
            "the client settles the message");
        var answer = broker.Connection.GetFrames(PerformativeCode.Disposition).Single();
        answer[0].AsBoolean().Should().BeFalse();
        answer[1].AsInt64().Should().Be(0);
        answer[3].AsBoolean().Should().BeTrue();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SettledMessageWithoutAnOutcomeIsUnknownAsync()
    {
        var broker = CreateSilentBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var publish = publisher.PublishAsync(Body).AsTask();
        await WaitForMessagesAsync(broker, 1);

        broker.Connection.Send(
            broker.Connection.GetLink(Address).Channel,
            PerformativeCode.Disposition,
            true,
            0u,
            AmqpValue.Null,
            true);

        var act = () => publish;
        await act.Should().ThrowAsync<PublishOutcomeUnknownException>();
    }

    [Fact(Timeout = TestTimeout)]
    public async Task BatchCompletesWithItsLastAnswerAsync()
    {
        var broker = CreateSilentBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var bodies = Enumerable.Range(0, 10).Select(i => new ReadOnlyMemory<byte>([(byte)i])).ToArray();

        await publisher.PublishBatchAsync(Array.Empty<ReadOnlyMemory<byte>>());
        var batch = publisher.PublishBatchAsync(bodies).AsTask();
        await WaitForMessagesAsync(broker, bodies.Length);
        var link = broker.Connection.GetLink(Address);
        broker.Connection.Settle(link, 1, 9, PerformativeCode.Accepted);
        await client.Management.DeleteQueueAsync("barrier");
        batch.IsCompleted.Should().BeFalse();
        broker.Connection.Settle(link, 0, 0, PerformativeCode.Accepted);

        await batch;
        var received = broker.Connection.Messages
            .Where(message => ReferenceEquals(message.Link, link))
            .Select(message => AmqpMessageView.Parse(message.Encoded).Body.Span[0])
            .ToArray();
        received.Should().Equal(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task BatchFailsWhenOneMessageIsRejectedAsync()
    {
        var broker = CreateSilentBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        IReadOnlyList<AmqpMessage> messages = [new AmqpMessage(Body), new AmqpMessage(Body), new AmqpMessage(Body)];
        var batch = publisher.PublishBatchAsync(messages).AsTask();
        await WaitForMessagesAsync(broker, messages.Count);
        var link = broker.Connection.GetLink(Address);

        broker.Connection.Settle(link, 1, last: null, PerformativeCode.Released);
        broker.Connection.Settle(link, 0, 2, PerformativeCode.Accepted);

        var act = () => batch;
        (await act.Should().ThrowAsync<AmqpPublishRejectedException>()).Which.Outcome.Should().Be(AmqpOutcome.Released);
    }

    private static FakeBroker CreateSilentBroker(CancellationToken cancellationToken) =>
        new(cancellationToken)
        {
            AcceptsMessages = false,
        };

    private static Task WaitForMessagesAsync(
        FakeBroker broker,
        int count) =>
        Eventually.TrueAsync(() => broker.Connection.Messages.Count == count, "the broker gets the messages");
}
