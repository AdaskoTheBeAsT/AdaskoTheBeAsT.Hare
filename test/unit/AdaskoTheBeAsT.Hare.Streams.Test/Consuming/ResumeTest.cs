using System;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Consuming;

/// <summary>Where a consumer goes on after it lost its connection.</summary>
public sealed class ResumeTest
{
    private static readonly StreamConsumerOptions FromFirst = new("s")
    {
        Offset = StreamOffset.First,
    };

    [Fact(Timeout = Limits.Test)]
    public async Task ItGoesOnAfterTheLastHandledMessageAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, log.HandleAsync);
        var peer = broker.Connections.ElementAt(1);
        broker.Subscriptions.Single().Start.Should().Be("1");

        peer.Deliver(0, TestChunk.Of(100, "a", "b", "c"));
        await peer.WaitForAsync(StreamCommandKey.Credit);
        peer.Drop();

        (await broker.WaitForSubscriptionsAsync(2))[^1].Start.Should().Be("4:103");
        broker.Connections.Last().Deliver(0, TestChunk.Of(100, "a", "b", "c", "d"));
        (await log.WaitAsync(4)).Should().Equal("100:a", "101:b", "102:c", "103:d");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AMessageThatIsHandledDuringTheReconnectIsNotRepeatedAsync()
    {
        var broker = new TestBroker();
        var gate = new HandlerGate();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, gate.HandleAsync);
        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a", "b", "c"));
        await gate.Entered;

        broker.Connections.ElementAt(1).Drop();
        (await broker.WaitForSubscriptionsAsync(2))[^1].Start.Should().Be("1");
        var peer = broker.Connections.Last();
        peer.Deliver(0, TestChunk.Of(0, "a", "b", "c"));
        gate.Open();
        await peer.WaitForAsync(StreamCommandKey.Credit);

        gate.Offsets.Should().Equal(0, 1, 2);
        peer.Get(StreamCommandKey.Credit).Should().ContainSingle();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamOffsetKind.Next)]
    [InlineData(StreamOffsetKind.Last)]
    [InlineData(StreamOffsetKind.Timestamp)]
    public async Task AnIdleConsumerKeepsThePlaceWhereItStartedAsync(StreamOffsetKind kind)
    {
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                ResolvedOffset = 40,
            },
        };
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            new StreamConsumerOptions("s")
            {
                Offset = Create(kind),
            },
            new HandlerLog().HandleAsync);

        broker.Script.ResolvedOffset = 99;
        broker.Connections.ElementAt(1).Drop();
        var requests = await broker.WaitForSubscriptionsAsync(2);

        requests.Select(request => request.Start).Should().Equal("4:40", "4:40");
        broker.Connections.Sum(peer => peer.Get(StreamCommandKey.ResolveOffsetSpec).Length).Should().Be(1);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamOffsetKind.Next, "3")]
    [InlineData(StreamOffsetKind.Last, "2")]
    [InlineData(StreamOffsetKind.Timestamp, "5:1000")]
    public async Task ABrokerThatCannotResolveAPlaceGetsItAgainAsync(
        StreamOffsetKind kind,
        string expected)
    {
        using var loggers = new RecordingLoggerFactory();
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                ResolvesOffsets = false,
            },
        };
        await using var client = broker.CreateClient(loggers: loggers);
        await using var consumer = await client.ConsumeAsync(
            new StreamConsumerOptions("s")
            {
                Offset = Create(kind),
            },
            new HandlerLog().HandleAsync);

        broker.Connections.ElementAt(1).Drop();
        await broker.WaitForSubscriptionsAsync(2);
        var peer = broker.Connections.Last();
        peer.Deliver(0, TestChunk.Of(7, "a"));
        await peer.WaitForAsync(StreamCommandKey.Credit);
        peer.Drop();
        var requests = await broker.WaitForSubscriptionsAsync(3);

        requests.Select(request => request.Start).Should().Equal(expected, expected, "4:8");
        loggers.Texts(305).Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task FirstStaysFirstUntilAMessageWasHandledAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, new HandlerLog().HandleAsync);

        broker.Connections.ElementAt(1).Drop();
        var requests = await broker.WaitForSubscriptionsAsync(2);

        requests.Select(request => request.Start).Should().Equal("1", "1");
        broker.Connections.Sum(peer => peer.Get(StreamCommandKey.ResolveOffsetSpec).Length).Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AStreamThatMovesIsConsumedAgainAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, log.HandleAsync);
        var peer = broker.Connections.ElementAt(1);
        peer.Deliver(0, TestChunk.Of(0, "a"));
        await peer.WaitForAsync(StreamCommandKey.Credit);

        peer.ReportUnavailable("another");
        peer.ReportUnavailable("s");

        var requests = await broker.WaitForSubscriptionsAsync(2);
        requests[^1].Start.Should().Be("4:1");
        (await broker.WaitForAsync(StreamCommandKey.Subscribe, 2)).Deliver(requests[^1].Id, TestChunk.Of(1, "b"));
        (await log.WaitAsync(2)).Should().Equal("0:a", "1:b");
        await broker.WaitForAsync(StreamCommandKey.Unsubscribe);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ManyLostConnectionsLoseAndRepeatNothingAsync()
    {
        const int count = 300;
        var broker = new TestBroker();
        var log = new HandlerLog();
        broker.Intercept = DeliverSomeAndDrop;
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, log.HandleAsync);

        var items = await log.WaitAsync(count);

        items.Take(count)
            .Should()
            .Equal(Enumerable.Range(0, count).Select(i => string.Create(CultureInfo.InvariantCulture, $"{i}:x")));
        broker.Connections.Count.Should().BeGreaterThan(10);
        return;

        static bool DeliverSomeAndDrop(
            BrokerConnection peer,
            ClientFrame frame)
        {
            if (frame.Key == StreamCommandKey.Subscribe)
            {
                var request = SubscribeRequest.Read(frame);
                var first = string.Equals(request.Start, "1", StringComparison.Ordinal)
                    ? 0
                    : ulong.Parse(request.Start[2..], CultureInfo.InvariantCulture);
                peer.AnswerNormally(frame);

                // The chunk starts too early, like a chunk of a real broker does.
                peer.Deliver(request.Id, TestChunk.Of(first - Math.Min(first, 2), "x", "x", "x", "x", "x", "x", "x"));
                return true;
            }

            if (frame.Key == StreamCommandKey.Credit)
            {
                peer.Drop();
            }

            return false;
        }
    }

    private static StreamOffset Create(StreamOffsetKind kind) =>
        kind switch
        {
            StreamOffsetKind.Next => StreamOffset.Next,
            StreamOffsetKind.Last => StreamOffset.Last,
            _ => StreamOffset.At(DateTimeOffset.FromUnixTimeSeconds(1)),
        };
}
