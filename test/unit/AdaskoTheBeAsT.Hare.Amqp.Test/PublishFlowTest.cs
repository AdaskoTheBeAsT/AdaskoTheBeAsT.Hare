using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>The limits for a publisher: its own window, the link credit and the window of the session.</summary>
public sealed class PublishFlowTest
{
    private const int TestTimeout = 30_000;
    private const string Address = "/queues/q";

    private static readonly AmqpPublisherOptions ToQueue = new()
    {
        Address = AmqpAddress.Queue("q"),
    };

    private static readonly byte[] Body = [1, 2, 3];

    [Fact(Timeout = TestTimeout)]
    public async Task FullWindowMakesCallsWaitAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            AcceptsMessages = false,
        };
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(
            ToQueue with
            {
                MaxUnconfirmed = 2,
            });
        using var cancellation = new CancellationTokenSource();
        var first = Task.WhenAll(publisher.PublishAsync(Body).AsTask(), publisher.PublishAsync(Body).AsTask());
        var canceled = publisher.PublishAsync(Body, cancellation.Token).AsTask();
        var waiting = publisher.PublishAsync(Body).AsTask();
        await WaitForTransfersAsync(broker, 2);

        await cancellation.CancelAsync();
        var act = () => canceled;
        await act.Should().ThrowAsync<OperationCanceledException>();
        await client.Management.DeleteQueueAsync("barrier");
        GetTransfers(broker).Should().HaveCount(2);

        var link = broker.Connection.GetLink(Address);
        broker.Connection.Settle(link, 0, 1, PerformativeCode.Accepted);
        await first;
        await WaitForTransfersAsync(broker, 3);
        broker.Connection.Settle(link, 2, 2, PerformativeCode.Accepted);
        await waiting;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task LinkCreditLimitsTheMessagesAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            LinkCredit = 2,
            RefillsCredit = false,
        };
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var link = broker.Connection.GetLink(Address);

        var publishes = Enumerable.Range(0, 5)
            .Select(i => publisher.PublishAsync(
                    new[]
                    {
                        (byte)i,
                    })
                .AsTask())
            .ToArray();
        await Task.WhenAll(publishes[..2]);
        await SendEchoAsync(broker, link, credit: 0);
        GetTransfers(broker).Should().HaveCount(2);

        broker.Connection.SendCredit(link, 1, 100);
        await publishes[2];
        await SendEchoAsync(broker, link, credit: 0);
        GetTransfers(broker).Should().HaveCount(3);

        broker.Connection.SendCredit(link, 10, 100);
        await Task.WhenAll(publishes);
        GetTransfers(broker).Select(frame => frame.Payload[^1]).Should().Equal(0, 1, 2, 3, 4);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task LowerCreditTakesEffectAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            RefillsCredit = false,
        };
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var link = broker.Connection.GetLink(Address);
        await publisher.PublishAsync(Body);

        await SendEchoAsync(broker, link, credit: 0);
        var publish = publisher.PublishAsync(Body).AsTask();
        var state = await SendEchoAsync(broker, link, credit: 0);
        state[5].AsInt64().Should().Be(1);
        state[6].AsInt64().Should().Be(0);
        publish.IsCompleted.Should().BeFalse();

        broker.Connection.SendCredit(link, 1, 100);
        await publish;
    }

    [Fact(Timeout = TestTimeout)]
    public async Task SessionWindowSplitsALargeMessageAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            MaxFrameSize = 512,
            SessionWindow = 3,
            RefillsCredit = false,
        };
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var link = broker.Connection.GetLink(Address);
        var body = Enumerable.Range(0, 2_000).Select(i => (byte)i).ToArray();

        var large = publisher.PublishAsync(body).AsTask();
        var small = publisher.PublishAsync(Body).AsTask();
        await SendEchoAsync(broker, link, credit: 5, window: 0);
        GetTransfers(broker).Should().HaveCount(3);
        broker.Connection.Messages.Should().BeEmpty();
        broker.Connection.SendCredit(link, 5, 1);
        await SendEchoAsync(broker, link, credit: 5, window: 0);
        GetTransfers(broker).Should().HaveCount(4);
        broker.Connection.SendCredit(link, 5, 10);

        await large;
        await small;
        var transfers = GetTransfers(broker);
        transfers.Should().OnlyContain(frame => frame.Bytes.Length <= 512);
        transfers.Select(frame => frame[5].AsBoolean()).Should().Equal(true, true, true, true, false, false);
        AmqpMessageView.Parse(broker.Connection.Messages.First().Encoded).Body.ToArray().Should().Equal(body);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task DrainUsesUpTheCreditAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            RefillsCredit = false,
        };
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var link = broker.Connection.GetLink(Address);
        await publisher.PublishAsync(Body);

        broker.Connection.SendCredit(link, 7, 100, drain: true);
        await Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Flow).Count == 1,
            "the client answers the drain request");
        var state = broker.Connection.GetFrames(PerformativeCode.Flow)[0];
        state[5].AsInt64().Should().Be(8);
        state[6].AsInt64().Should().Be(0);

        link.DeliveryCount = 8;
        var publish = publisher.PublishAsync(Body).AsTask();
        await SendEchoAsync(broker, link, credit: 0);
        GetTransfers(broker).Should().ContainSingle();
        broker.Connection.SendCredit(link, 1, 100);
        await Eventually.TrueAsync(() => GetTransfers(broker).Length == 2, "the message is sent");
        broker.Connection.Settle(
            link,
            (uint)GetTransfers(broker)[1][1].AsInt64(),
            last: null,
            PerformativeCode.Accepted);
        await publish;
    }

    [Theory(Timeout = TestTimeout)]
    [InlineData(1)]
    [InlineData(1_200)]
    public async Task NumbersWrapAroundAsync(int size)
    {
        const uint Start = uint.MaxValue - 10;
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            InitialSequenceNumber = Start,
            MaxFrameSize = 512,
            SessionWindow = 4,
            LinkCredit = 4,
        };
        await using var client = broker.CreateClient(options => options with
        {
            InitialSequenceNumber = Start,
        });
        await using var publisher = await client.CreatePublisherAsync(
            ToQueue with
            {
                MaxUnconfirmed = 8,
            });
        var bodies = Enumerable.Range(0, 60).Select(i => Enumerable.Repeat((byte)i, size).ToArray()).ToArray();

        await Task.WhenAll(bodies.Select(body => publisher.PublishAsync(body).AsTask()));

        var messages = broker.Connection.Messages.ToArray();
        var expectedIds = Enumerable.Range(0, bodies.Length).Select(i => unchecked(Start + (uint)i)).ToArray();
        messages.Select(message => message.DeliveryId).Should().Equal(expectedIds);

        // Calls that waited for a place in the window can overtake each other.
        var bytes = messages.Select(message => message.Encoded.Span[^1]).Order().ToArray();
        bytes.Should().Equal(bodies.Select(body => body[0]));
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RangeCrossesTheHighestNumberAsync()
    {
        const uint Start = uint.MaxValue - 2;
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            InitialSequenceNumber = Start,
            AcceptsMessages = false,
        };
        await using var client = broker.CreateClient(options => options with
        {
            InitialSequenceNumber = Start,
        });
        await using var publisher = await client.CreatePublisherAsync(ToQueue);
        var publishes = Enumerable.Range(0, 6).Select(_ => publisher.PublishAsync(Body).AsTask()).ToArray();
        await WaitForTransfersAsync(broker, publishes.Length);

        broker.Connection.Settle(broker.Connection.GetLink(Address), Start + 1, 1, PerformativeCode.Accepted);
        await Task.WhenAll(publishes[1..5]);
        publishes[0].IsCompleted.Should().BeFalse();
        publishes[5].IsCompleted.Should().BeFalse();

        broker.Connection.Settle(broker.Connection.GetLink(Address), Start, 2, PerformativeCode.Accepted);
        await Task.WhenAll(publishes);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task TooLargeMessageFailsAloneAsync()
    {
        var broker = new FakeBroker(TestContext.Current.CancellationToken)
        {
            MaxMessageSize = 100,
        };
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(ToQueue);

        var act = () => publisher.PublishAsync(new byte[101]).AsTask();

        await act.Should().ThrowAsync<ArgumentException>();
        await publisher.PublishAsync(Body);
        broker.Connection.Messages.Should().ContainSingle();
    }

    /// <summary>Sends the flow state, waits for the state of the client and returns it.</summary>
    private static async Task<BrokerFrame> SendEchoAsync(
        FakeBroker broker,
        BrokerLink link,
        uint credit,
        uint window = 100)
    {
        var count = broker.Connection.GetFrames(PerformativeCode.Flow).Count;
        broker.Connection.SendCredit(link, credit, window, echo: true);
        await Eventually.TrueAsync(
            () => broker.Connection.GetFrames(PerformativeCode.Flow).Count > count,
            "the client sends its state");
        return broker.Connection.GetFrames(PerformativeCode.Flow)[count];
    }

    private static BrokerFrame[] GetTransfers(FakeBroker broker)
    {
        var link = broker.Connection.GetLink(Address);
        return
            [.. broker.Connection.GetFrames(PerformativeCode.Transfer).Where(frame => frame.Channel == link.Channel)];
    }

    private static Task WaitForTransfersAsync(
        FakeBroker broker,
        int count) =>
        Eventually.TrueAsync(() => GetTransfers(broker).Length == count, "the broker gets the messages");
}
