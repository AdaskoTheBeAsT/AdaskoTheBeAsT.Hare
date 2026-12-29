using System;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Consuming;

/// <summary>What happens when handlers fail, and when a consumer is closed while they run.</summary>
public sealed class HandlerTest
{
    private static readonly TimeSpan ShortTimeout = TimeSpan.FromMilliseconds(100);

    private static readonly StreamConsumerOptions FromFirst = new("s")
    {
        Offset = StreamOffset.First,
    };

    private static readonly StreamConsumerOptions Tracked =
        FromFirst with
        {
            Name = "n",
            Tracking = StreamOffsetTracking.Automatic,
        };

    [Fact(Timeout = Limits.Test)]
    public async Task AnErrorStopsTheConsumerAsync()
    {
        using var loggers = new RecordingLoggerFactory();
        var broker = new TestBroker();
        var log = new HandlerLog();
        var error = new InvalidOperationException("broken");
        await using var client = broker.CreateClient(loggers: loggers);
        await using var consumer = await client.ConsumeAsync(
            Tracked,
            (
                    delivery,
                    cancellationToken) =>
                delivery.Offset == 1 ? throw error : log.HandleAsync(delivery, cancellationToken));

        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a", "b", "c"));
        await consumer.Completion;

        consumer.CloseReason!.InnerException.Should().BeSameAs(error);
        consumer.CloseReason.Message.Should().Contain("offset 1 ").And.Contain("broken");
        log.Items.Should().Equal("0:a");
        broker.Script.StoredOffsets.Values.Should().Equal(0UL);
        loggers.Texts(307).Should().ContainSingle();
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "only the first connection is left");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AnErrorCanBeSkippedAsync()
    {
        using var metrics = new MetricRecorder();
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient(meters: metrics);
        await using var consumer = await client.ConsumeAsync(
            FromFirst with
            {
                OnHandlerError = StreamHandlerErrorAction.Skip,
            },
            (
                    delivery,
                    cancellationToken) =>
                delivery.Offset == 1
                    ? throw new InvalidOperationException("broken")
                    : log.HandleAsync(delivery, cancellationToken));

        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a", "b", "c"));

        (await log.WaitAsync(2)).Should().Equal("0:a", "2:c");
        metrics[HareDiagnosticNames.HandlerErrors].Should().Be(1);
        metrics[HareDiagnosticNames.MessagesConsumed].Should().Be(3);
        consumer.CloseReason.Should().BeNull();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ACloseWaitsForTheRunningHandlerAndStoresItsOffsetAsync()
    {
        var broker = new TestBroker();
        var gate = new HandlerGate();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(Tracked, gate.HandleAsync);
        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a", "b", "c"));
        await gate.Entered;

        var closing = consumer.DisposeAsync().AsTask();
        await Task.Delay(50);
        closing.IsCompleted.Should().BeFalse();
        consumer.Completion.IsCompleted.Should().BeFalse();
        gate.Open();
        await closing;

        gate.Offsets.Should().Equal(0UL);
        gate.IsStopRequested.Should().BeFalse();
        broker.Script.StoredOffsets.Values.Should().Equal(0UL);
        consumer.CloseReason.Should().BeOfType<ConnectionClosedException>().Which.IsClientInitiated.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ASlowHandlerIsCanceledAfterTheCloseTimeoutAsync()
    {
        using var metrics = new MetricRecorder();
        var broker = new TestBroker();
        var gate = new HandlerGate();
        await using var client = broker.CreateClient(
            options => options with
            {
                CloseTimeout = ShortTimeout,
            },
            meters: metrics);
        await using var consumer = await client.ConsumeAsync(FromFirst, gate.HandleObedientlyAsync);
        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a", "b"));
        await gate.Entered;

        await consumer.DisposeAsync();

        gate.Offsets.Should().Equal(0UL);
        gate.IsStopRequested.Should().BeTrue();
        metrics[HareDiagnosticNames.HandlerErrors].Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AHandlerThatNeverEndsDoesNotBlockTheCloseAsync()
    {
        using var loggers = new RecordingLoggerFactory();
        var broker = new TestBroker();
        var gate = new HandlerGate();
        await using var client = broker.CreateClient(
            options => options with
            {
                CloseTimeout = ShortTimeout,
            },
            loggers: loggers);
        await using var consumer = await client.ConsumeAsync(Tracked, gate.HandleAsync);
        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a", "b"));
        await gate.Entered;

        await client.DisposeAsync();

        gate.IsStopRequested.Should().BeTrue();
        loggers.Texts(308).Should().ContainSingle();
        broker.Transports.OpenCount.Should().Be(0);
        broker.Script.StoredOffsets.Should().BeEmpty();
        gate.Open();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task AHandlerThatWaitsForTheCloseDoesNotBlockItForeverAsync()
    {
        var broker = new TestBroker();
        var consumer = new TaskCompletionSource<StreamConsumer>(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var client = broker.CreateClient(options => options with
        {
            CloseTimeout = ShortTimeout,
        });
        await using var created = await client.ConsumeAsync(
            FromFirst,
            async (
                _,
                _) =>
            {
                await (await consumer.Task).DisposeAsync();
                handled.SetResult();
            });
        consumer.SetResult(created);

        broker.Connections.ElementAt(1).Deliver(0, TestChunk.Of(0, "a"));
        await handled.Task;

        created.Completion.IsCompleted.Should().BeTrue();
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ClosingManyTimesAtOnceIsTheSameAsOnceAsync()
    {
        var broker = new TestBroker();
        var log = new HandlerLog();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(Tracked, log.HandleAsync);
        var peer = broker.Connections.ElementAt(1);
        peer.Deliver(0, TestChunk.Of(0, "a"));
        await peer.WaitForAsync(StreamCommandKey.Credit);

        await Task.WhenAll(
            Enumerable.Range(0, 20)
                .Select(i =>
                    Task.Run(() => (i % 2 == 0 ? consumer.DisposeAsync() : client.DisposeAsync()).AsTask())));
        await consumer.DisposeAsync();

        broker.Transports.OpenCount.Should().Be(0);
        peer.Get(StreamCommandKey.Unsubscribe).Should().ContainSingle();
        peer.Get(StreamCommandKey.StoreOffset).Should().ContainSingle();
    }

    [Theory(Timeout = Limits.Test)]
    [InlineData(StreamCommandKey.Metadata)]
    [InlineData(StreamCommandKey.QueryOffset)]
    [InlineData(StreamCommandKey.ResolveOffsetSpec)]
    [InlineData(StreamCommandKey.Subscribe)]
    public async Task ClosingDoesNotWaitForAConsumerThatIsStillOpenedAsync(int silentCommand)
    {
        var broker = new TestBroker
        {
            Intercept = (
                _,
                frame) => frame.Key == silentCommand,
        };
        await using var client = broker.CreateClient();
        var opening = client.ConsumeAsync(
            Tracked with
            {
                Offset = StreamOffset.Next,
            },
            new HandlerLog().HandleAsync);
        await broker.WaitForAsync((ushort)silentCommand);

        await client.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(4));

        (await FluentActions.Awaiting(() => opening).Should().ThrowAsync<ConnectionClosedException>())
            .Which.IsClientInitiated.Should()
            .BeTrue();
        broker.Transports.OpenCount.Should().Be(0);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task ClosingDoesNotWaitForAConsumerThatReconnectsAsync()
    {
        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(FromFirst, new HandlerLog().HandleAsync);
        broker.Intercept = static (
            _,
            frame) => frame.Key == StreamCommandKey.Subscribe;
        broker.Connections.ElementAt(1).Drop();
        await broker.WaitForSubscriptionsAsync(2);

        await consumer.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(4));

        consumer.Completion.IsCompleted.Should().BeTrue();
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "only the first connection is left");
    }

    [Fact(Timeout = Limits.Test)]
    public async Task OpeningCanBeCanceledAsync()
    {
        using var cancellation = new System.Threading.CancellationTokenSource();
        var broker = new TestBroker
        {
            Intercept = static (
                _,
                frame) => frame.Key == StreamCommandKey.Subscribe,
        };
        await using var client = broker.CreateClient();
        var opening = client.ConsumeAsync(FromFirst, new HandlerLog().HandleAsync, cancellation.Token);
        await broker.WaitForSubscriptionsAsync(1);

        await cancellation.CancelAsync();

        await FluentActions.Awaiting(() => opening).Should().ThrowAsync<OperationCanceledException>();
        await Eventually.TrueAsync(() => broker.Transports.OpenCount == 1, "only the first connection is left");
    }
}
