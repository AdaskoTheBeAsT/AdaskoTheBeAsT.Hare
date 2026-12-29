using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Consuming;

public sealed class SuperStreamConsumerTest
{
    private static readonly string[] Partitions = ["p-0", "p-1", "p-2"];

    private static readonly StreamConsumerOptions Options = new("p")
    {
        Offset = StreamOffset.First,
        Name = "n",
        Tracking = StreamOffsetTracking.Manual,
    };

    [Fact(Timeout = Limits.Test)]
    public async Task EveryPartitionIsConsumedAsync()
    {
        var broker = CreateBroker();
        var items = new ConcurrentQueue<string>();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeSuperStreamAsync(
            Options with
            {
                SingleActiveConsumer = true,
            },
            (
                delivery,
                _) =>
            {
                items.Enqueue($"{delivery.Stream}:{Encoding.UTF8.GetString(delivery.Body.Span)}");
                return ValueTask.CompletedTask;
            });
        var peer = broker.Connections.ElementAt(1);

        // Partitions subscribe concurrently, so a subscription ID is not a response count.
        var updates = 0;
        foreach (var request in broker.Subscriptions)
        {
            request.Properties.Should().BeEquivalentTo("name=n", "single-active-consumer=true", "super-stream=p");
            peer.UpdateConsumer(request.Id, request.Id, isActive: true);
            updates++;
            var response = await peer.WaitForAsync(
                StreamCommandKey.ConsumerUpdate | StreamCommandKey.ResponseFlag,
                updates);
            response.CorrelationId.Should().Be(request.Id);
            peer.Deliver(request.Id, TestChunk.Of(0, $"for {request.Stream}"));
        }

        await Eventually.TrueAsync(() => items.Count == 3, "every partition delivers");
        items.Should().BeEquivalentTo("p-0:for p-0", "p-1:for p-1", "p-2:for p-2");
        consumer.SuperStream.Should().Be("p");
        consumer.Partitions.Should().Equal(Partitions);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task OffsetsAreStoredPerPartitionAsync()
    {
        var broker = CreateBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeSuperStreamAsync(Options, new HandlerLog().HandleAsync);

        consumer.StoreOffset("p-1", 5);
        await consumer.DisposeAsync();

        FluentActions.Invoking(() => consumer.StoreOffset("p-9", 5)).Should().Throw<ArgumentException>();
        broker.Script.StoredOffsets.Should().ContainSingle();
        broker.Script.StoredOffsets["n@p-1"].Should().Be(5);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ClosingWaitsForAPartitionThatIsStillOpenedAsync()
    {
        var broker = CreateBroker();
        broker.Intercept = static (
                _,
                frame) =>
            frame.Key == StreamCommandKey.Subscribe
            && string.Equals(SubscribeRequest.Read(frame).Stream, "p-1", StringComparison.Ordinal);
        await using var client = broker.CreateClient();
        var opening = client.ConsumeSuperStreamAsync(Options, new HandlerLog().HandleAsync);
        await broker.WaitForSubscriptionsAsync(3);

        await client.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(4));

        (await FluentActions.Awaiting(() => opening).Should().ThrowAsync<ConnectionClosedException>())
            .Which.IsClientInitiated.Should()
            .BeTrue();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AMissingPartitionIsReportedAndNothingIsLeftAsync()
    {
        var broker = CreateBroker();
        broker.Script.MissingStreams["p-2"] = true;
        await using var client = broker.CreateClient();

        await FluentActions.Awaiting(() => client.ConsumeSuperStreamAsync(Options, new HandlerLog().HandleAsync))
            .Should()
            .ThrowAsync<BrokerException>();

        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "only the first connection is left");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task OnePartitionThatEndsEndsAllAsync()
    {
        var broker = CreateBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeSuperStreamAsync(Options, FailAsync);
        var request =
            broker.Subscriptions.Single(entry => string.Equals(entry.Stream, "p-1", StringComparison.Ordinal));

        broker.Connections.ElementAt(1).Deliver(request.Id, TestChunk.Of(0, "a"));
        await consumer.Completion;

        consumer.CloseReason!.InnerException.Should().BeOfType<InvalidOperationException>();
        consumer.CloseReason.Message.Should().Contain("p-1");
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "only the first connection is left");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task NewlyAddedPartitionsAreDiscoveredPeriodicallyAndConsumedAsync()
    {
        var time = new FakeTimeProvider();
        var broker = CreateBroker();
        var items = new ConcurrentQueue<string>();
        await using var client = broker.CreateClient(time: time);
        await using var consumer = await client.ConsumeSuperStreamAsync(
            Options with
            {
                PartitionRefreshInterval = TimeSpan.FromSeconds(10),
            },
            (
                delivery,
                _) =>
            {
                items.Enqueue($"{delivery.Stream}:{Encoding.UTF8.GetString(delivery.Body.Span)}");
                return ValueTask.CompletedTask;
            });
        consumer.Partitions.Should().Equal("p-0", "p-1", "p-2");

        broker.Script.Partitions = ["p-0", "p-1", "p-2", "p-3"];
        time.Advance(TimeSpan.FromSeconds(10));

        await Eventually.TrueAsync(() => consumer.Partitions.Count == 4, "the fourth partition is discovered");
        consumer.Partitions.Should().Equal("p-0", "p-1", "p-2", "p-3");

        var request = broker.Subscriptions.Single(static s => string.Equals(s.Stream, "p-3", StringComparison.Ordinal));
        var peer = broker.Connections.ElementAt(1);
        peer.Deliver(request.Id, TestChunk.Of(0, "from-new"));
        await Eventually.TrueAsync(() => items.Count == 1, "the new partition delivers");
        items.Should().Equal("p-3:from-new");

        consumer.StoreOffset("p-3", 7);
        await consumer.DisposeAsync();
        broker.Script.StoredOffsets["n@p-3"].Should().Be(7);
        await client.DisposeAsync();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RefreshPartitionsAsyncDiscoversAddedPartitionsOnDemandAsync()
    {
        var broker = CreateBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeSuperStreamAsync(
            Options with
            {
                PartitionRefreshInterval = TimeSpan.Zero,
            },
            new HandlerLog().HandleAsync);

        broker.Script.Partitions = ["p-0", "p-1", "p-2", "p-3"];
        var updated = await consumer.RefreshPartitionsAsync();

        updated.Should().Equal("p-0", "p-1", "p-2", "p-3");
        consumer.Partitions.Should().Equal("p-0", "p-1", "p-2", "p-3");
        broker.Subscriptions.Select(static s => s.Stream).Should().Contain("p-3");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task FailureInNewlyDiscoveredPartitionEndsSuperStreamConsumerAsync()
    {
        var broker = CreateBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeSuperStreamAsync(
            Options with
            {
                PartitionRefreshInterval = TimeSpan.Zero,
            },
            FailAsync);

        broker.Script.Partitions = ["p-0", "p-1", "p-2", "p-3"];
        await consumer.RefreshPartitionsAsync();

        var request = broker.Subscriptions.Single(static s => string.Equals(s.Stream, "p-3", StringComparison.Ordinal));
        broker.Connections.ElementAt(1).Deliver(request.Id, TestChunk.Of(0, "boom"));
        await consumer.Completion;

        consumer.CloseReason!.InnerException.Should().BeOfType<InvalidOperationException>();
        consumer.CloseReason.Message.Should().Contain("p-3");
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "only the first connection is left");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task TransientFailureDuringPeriodicRefreshDoesNotEndConsumerAsync()
    {
        var time = new FakeTimeProvider();
        var broker = CreateBroker();
        await using var client = broker.CreateClient(time: time);
        await using var consumer = await client.ConsumeSuperStreamAsync(
            Options with
            {
                PartitionRefreshInterval = TimeSpan.FromSeconds(5),
            },
            new HandlerLog().HandleAsync);

        broker.Script.Partitions = ["p-0", "p-1", "p-2", "p-3"];
        broker.Script.MissingStreams["p-3"] = true;
        time.Advance(TimeSpan.FromSeconds(5));
        await Eventually.TrueAsync(
            () => broker.Connections.First().Get(StreamCommandKey.Partitions).Length >= 2,
            "the failing refresh runs");

        consumer.Completion.IsCompleted.Should().BeFalse();
        consumer.Partitions.Should().Equal("p-0", "p-1", "p-2");

        broker.Script.MissingStreams.TryRemove("p-3", out _);
        time.Advance(TimeSpan.FromSeconds(5));

        await Eventually.TrueAsync(() => consumer.Partitions.Count == 4, "the next tick subscribes to p-3");
        consumer.Partitions.Should().Equal("p-0", "p-1", "p-2", "p-3");
    }

    private static ValueTask FailAsync(
        StreamDelivery delivery,
        CancellationToken cancellationToken) =>
        throw new InvalidOperationException("broken");

    private static TestBroker CreateBroker() =>
        new()
        {
            Script = new BrokerScript
            {
                Partitions = Partitions,
            },
        };
}
