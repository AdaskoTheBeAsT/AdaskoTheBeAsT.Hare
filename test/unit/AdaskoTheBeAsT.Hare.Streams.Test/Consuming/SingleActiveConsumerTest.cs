using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Consuming;

public sealed class SingleActiveConsumerTest
{
    private const ushort Answer = StreamCommandKey.ConsumerUpdate | StreamCommandKey.ResponseFlag;
    private const string Key = "n@s";

    private static readonly StreamConsumerOptions Untracked = new("s")
    {
        Offset = StreamOffset.First,
        Name = "n",
        SingleActiveConsumer = true,
    };

    private static readonly StreamConsumerOptions Tracked = Untracked with
    {
        Tracking = StreamOffsetTracking.Automatic,
    };

    [Fact(Timeout = Limits.Test)]
    public async Task AConsumerThatTakesOverStartsAfterTheStoredOffsetAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(Tracked, log.HandleAsync);
        var peer = broker.Connections.ElementAt(1);
        broker.Subscriptions.Single().Properties.Should().BeEquivalentTo("name=n", "single-active-consumer=true");
        broker.Script.StoredOffsets[Key] = 9;

        peer.UpdateConsumer(77, 0, isActive: true);

        (await ReadAnswerAsync(peer)).Should().Be((77U, "4:10"));
        peer.Deliver(0, TestChunk.Of(8, "a", "b", "c"));
        (await log.WaitAsync(1)).Should().Equal("10:c");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ItsOwnPlaceCountsWhenItIsFurtherAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(Untracked, new HandlerLog().HandleAsync);
        var peer = broker.Connections.ElementAt(1);

        peer.UpdateConsumer(1, 0, isActive: true);
        (await ReadAnswerAsync(peer)).Should().Be((1U, "1"));
        peer.Deliver(0, TestChunk.Of(0, "a", "b"));
        await peer.WaitForAsync(StreamCommandKey.Credit);
        peer.UpdateConsumer(2, 0, isActive: false);
        (await ReadAnswerAsync(peer, 2)).Should().Be((2U, "0"));
        peer.UpdateConsumer(3, 0, isActive: true);

        (await ReadAnswerAsync(peer, 3)).Should().Be((3U, "4:2"));
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnInactiveConsumerHandlesNothingAndReturnsTheCreditAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            Untracked with
            {
                InitialCredit = 1,
            },
            log.HandleAsync);
        var peer = broker.Connections.ElementAt(1);

        for (var i = 1; i <= 3; i++)
        {
            peer.Deliver(0, TestChunk.Of(0, "a"));
            (await peer.WaitForAsync(StreamCommandKey.Credit, i)).Body.Should().Equal(0, 0, 1);
        }

        log.Items.Should().BeEmpty();
        broker.Connections.Should().HaveCount(2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheOffsetIsStoredBeforeAnotherConsumerTakesOverAsync()
    {
        var broker = new TestBroker();
        var gate = new HandlerGate();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(Tracked, gate.HandleAsync);
        var peer = broker.Connections.ElementAt(1);
        peer.UpdateConsumer(1, 0, isActive: true);
        await ReadAnswerAsync(peer);
        peer.Deliver(0, TestChunk.Of(0, "a", "b"));
        peer.Deliver(0, TestChunk.Of(2, "c"));
        await gate.Entered;

        peer.UpdateConsumer(2, 0, isActive: false);
        await Task.Delay(30);
        peer.Get(Answer).Should().ContainSingle();
        gate.Open();

        (await ReadAnswerAsync(peer, 2)).Should().Be((2U, "0"));
        gate.Offsets.Should().Equal(0UL);
        broker.Script.StoredOffsets[Key].Should().Be(0);
        var keys = peer.Frames.Select(frame => frame.Key).ToList();
        keys.IndexOf(StreamCommandKey.StoreOffset).Should().BeLessThan(keys.LastIndexOf(StreamCommandKey.QueryOffset));
        keys.LastIndexOf(StreamCommandKey.QueryOffset).Should().BeLessThan(keys.LastIndexOf(Answer));
        await peer.WaitForAsync(StreamCommandKey.Credit, 2);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnOffsetThatIsNotStoredEndsTheSubscriptionInsteadOfAnAnswerAsync()
    {
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.StoreOffset,
        };
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(Tracked, new HandlerLog().HandleAsync);
        var peer = broker.Connections.ElementAt(1);
        peer.UpdateConsumer(1, 0, isActive: true);
        await ReadAnswerAsync(peer);
        peer.Deliver(0, TestChunk.Of(0, "a"));
        await peer.WaitForAsync(StreamCommandKey.Credit);

        peer.UpdateConsumer(2, 0, isActive: false);

        await broker.WaitForSubscriptionsAsync(2);
        await broker.WaitForAsync(StreamCommandKey.Unsubscribe);
        peer.Get(Answer).Should().ContainSingle();
        consumer.CloseReason.Should().BeNull();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AQuickChangeLeavesTheConsumerInactiveAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(Tracked, log.HandleAsync);
        var peer = broker.Connections.ElementAt(1);

        peer.UpdateConsumer(1, 0, isActive: true);
        peer.UpdateConsumer(2, 0, isActive: false);
        peer.Deliver(0, TestChunk.Of(0, "a"));

        (await ReadAnswerAsync(peer, 1)).Correlation.Should().Be(1);
        (await ReadAnswerAsync(peer, 2)).Should().Be((2U, "0"));
        await peer.WaitForAsync(StreamCommandKey.Credit);
        log.Items.Should().BeEmpty();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnUnknownConsumerIsAnsweredTooAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(Tracked, new HandlerLog().HandleAsync);
        var peer = broker.Connections.ElementAt(1);

        peer.UpdateConsumer(5, 99, isActive: true);

        (await ReadAnswerAsync(peer)).Should().Be((5U, "0"));
    }

    private static async Task<(uint Correlation, string Start)> ReadAnswerAsync(
        BrokerConnection peer,
        int count = 1)
    {
        var frame = await peer.WaitForAsync(Answer, count);
        var reader = frame.ReadRequest();
        reader.U16().Should().Be(1);
        return (frame.CorrelationId, reader.OffsetSpec());
    }
}
