using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Consuming;

public sealed class OffsetTrackingTest
{
    private const string Key = "n@s";

    private static readonly StreamConsumerOptions Manual = new("s")
    {
        Offset = StreamOffset.First,
        Name = "n",
        Tracking = StreamOffsetTracking.Manual,
    };

    private static readonly StreamConsumerOptions Automatic = Manual with
    {
        Tracking = StreamOffsetTracking.Automatic,
    };

    [Fact(Timeout = Limits.Test)]
    public async Task AStoredOffsetHasPrecedenceAsync()
    {
        var broker = new TestBroker();
        broker.Script.StoredOffsets[Key] = 9;
        await using var client = broker.CreateClient();

        await using var consumer = await client.ConsumeAsync(
            Manual with
            {
                Offset = StreamOffset.Next,
            },
            new HandlerLog().HandleAsync);

        broker.Subscriptions.Single().Start.Should().Be("4:10");
        broker.Connections.ElementAt(1).Get(StreamCommandKey.ResolveOffsetSpec).Should().BeEmpty();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task OnlyLargerOffsetsAreStoredAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        var consumer = await client.ConsumeAsync(Manual, new HandlerLog().HandleAsync);
        var peer = broker.Connections.ElementAt(1);
        foreach (var offset in new ulong[]
                 {
                     5,
                     3,
                     5,
                     7,
                     7,
                 })
        {
            consumer.StoreOffset(offset);
        }

        await consumer.DisposeAsync();

        peer.Get(StreamCommandKey.StoreOffset).Select(ReadOffset).Should().Equal(5, 7);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TheHandlerCanStoreTheOffsetOfItsMessageAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            Manual,
            (
                delivery,
                _) =>
            {
                if (delivery.Offset == 1)
                {
                    delivery.StoreOffset();
                }

                return ValueTask.CompletedTask;
            });

        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a", "b", "c"));
        await consumer.DisposeAfterAsync(broker.Connections.ElementAt(1), chunks: 1);

        broker.Script.StoredOffsets[Key].Should().Be(1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task StoringNeedsTheOptionAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            new StreamConsumerOptions("s")
            {
                Name = "n",
            },
            new HandlerLog().HandleAsync);

        FluentActions.Invoking(() => consumer.StoreOffset(1)).Should().Throw<InvalidOperationException>();
        broker.Connections.ElementAt(1).Get(StreamCommandKey.QueryOffset).Should().BeEmpty();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ManyMessagesAreStoredWithOneOffsetAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            Automatic with
            {
                AutoStoreMessageCount = 3,
            },
            new HandlerLog().HandleAsync);
        var peer = broker.Connections.ElementAt(1);

        peer.Deliver(0, TestChunk.Of(0, "a", "b", "c", "d", "e", "f", "g"));
        await consumer.DisposeAfterAsync(peer, chunks: 1);

        peer.Get(StreamCommandKey.StoreOffset).Select(ReadOffset).Should().Equal(2, 5, 6);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task FewMessagesAreStoredAfterSomeTimeAsync()
    {
        var time = new FakeTimeProvider();
        var broker = new TestBroker
        {
            Script = new BrokerScript
            {
                HeartbeatSeconds = 0,
            },
        };
        await using var client = broker.CreateClient(
            options => options with
            {
                Heartbeat = TimeSpan.Zero,
            },
            time);
        await using var consumer = await client.ConsumeAsync(Automatic, new HandlerLog().HandleAsync);
        var peer = broker.Connections.ElementAt(1);
        peer.Deliver(0, TestChunk.Of(0, "a", "b"));
        await peer.WaitForAsync(StreamCommandKey.Credit);

        time.Advance(Automatic.AutoStoreInterval - TimeSpan.FromMilliseconds(1));
        await Task.Delay(30);
        peer.Get(StreamCommandKey.StoreOffset).Should().BeEmpty();
        time.Advance(TimeSpan.FromMilliseconds(1));
        ReadOffset(await peer.WaitForAsync(StreamCommandKey.StoreOffset)).Should().Be(1);

        time.Advance(Automatic.AutoStoreInterval * 3);
        await Task.Delay(30);
        peer.Get(StreamCommandKey.StoreOffset).Should().ContainSingle();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnOffsetThatWasLostIsStoredAgainAsync()
    {
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.StoreOffset,
        };
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(Manual, new HandlerLog().HandleAsync);
        consumer.StoreOffset(5);
        await broker.Connections.ElementAt(1).WaitForAsync(StreamCommandKey.StoreOffset);

        broker.Intercept = null;
        broker.Connections.ElementAt(1).Drop();
        await broker.WaitForAsync(StreamCommandKey.StoreOffset, 2);
        await consumer.DisposeAsync();

        broker.Script.StoredOffsets[Key].Should().Be(5);
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheLastOffsetIsStoredWithoutTheConnectionOfTheConsumerAsync(bool isSingleActive)
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            Automatic with
            {
                SingleActiveConsumer = isSingleActive,
            },
            new HandlerLog().HandleAsync);
        var peer = broker.Connections.ElementAt(1);
        if (isSingleActive)
        {
            peer.UpdateConsumer(1, 0, isActive: true);
            await peer.WaitForAsync(StreamCommandKey.ConsumerUpdate | StreamCommandKey.ResponseFlag);
        }

        peer.Deliver(0, TestChunk.Of(0, "a", "b"));
        await peer.WaitForAsync(StreamCommandKey.Credit);
        broker.Intercept = static (
            _,
            frame) => frame.Key == StreamCommandKey.Subscribe;
        peer.Drop();
        await broker.WaitForSubscriptionsAsync(2);
        await consumer.DisposeAsync();

        // A single active consumer without a connection was already replaced by another one.
        broker.Script.StoredOffsets.Values.Should().Equal(isSingleActive ? [] : [1UL]);
        broker.Connections.First().Get(StreamCommandKey.StoreOffset).Should().HaveCount(isSingleActive ? 0 : 1);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnOffsetThatTheBrokerDoesNotStoreIsLoggedAsync()
    {
        using var loggers = new RecordingLoggerFactory();
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.StoreOffset,
        };
        await using var client = broker.CreateClient(loggers: loggers);
        await using var consumer = await client.ConsumeAsync(Automatic, new HandlerLog().HandleAsync);

        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a"));
        await consumer.DisposeAfterAsync(broker.Connections.ElementAt(1), chunks: 1);

        loggers.Texts(309).Should().ContainSingle();
        broker.Transports.OpenCount.Should().Be(1);
    }

    private static ulong ReadOffset(ClientFrame frame)
    {
        var reader = frame.Read();
        reader.Str().Should().Be("n");
        reader.Str().Should().Be("s");
        return reader.U64();
    }
}
