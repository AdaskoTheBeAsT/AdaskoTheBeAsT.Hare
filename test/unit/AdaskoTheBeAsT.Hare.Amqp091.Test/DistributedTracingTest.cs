using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test;

[Collection(nameof(AllocationGroup))]
public sealed class DistributedTracingTest
{
    [Fact(Timeout = Limits.Test)]
    public async Task PropagatesTraceContextFromPublishToConsumerHandlerAsync()
    {
        var activities = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo =
                source => string.Equals(source.Name, HareDiagnosticNames.ActivitySourceName, StringComparison.Ordinal),
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => activities.Enqueue(activity),
        };
        ActivitySource.AddActivityListener(listener);

        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var publisher = client.CreatePublisher();

        var originalProperties = new Amqp091Properties
        {
            MessageId = "m-1",
            CorrelationId = "c-1",
        };
        await publisher.PublishAsync("orders-ex", "orders.new", "hello"u8.ToArray(), originalProperties);
        originalProperties.Headers.Should().BeNull();

        var published = broker.Connection.Messages.Single();
        var wireProperties = PropertiesCodec.Read(published.Header.AsSpan(12));
        wireProperties.Headers.Should().NotBeNull();
        wireProperties.Headers.TryGetValue(HareDiagnosticNames.TraceParentHeader, out _).Should().BeTrue();

        var seenInHandler = new TaskCompletionSource<Activity?>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "orders-q",
                ConsumerTag = "ct",
            },
            (
                _,
                _) =>
            {
                seenInHandler.TrySetResult(Activity.Current);
                return ValueTask.CompletedTask;
            });
        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1, "hello", wireProperties);
        await broker.Connection.WaitForSettlementsAsync(1);

        var handlerActivity = await seenInHandler.Task.WaitAsync(TimeSpan.FromSeconds(5));
        handlerActivity.Should().NotBeNull();

        var recorded = activities.ToArray();
        var publishSpan = recorded.Single(a => a.Kind == ActivityKind.Producer);
        var processSpan = recorded.Single(a => a.Kind == ActivityKind.Consumer);

        publishSpan.DisplayName.Should().Be("publish orders-ex");
        publishSpan.GetTagItem(HareDiagnosticNames.ProtocolTag).Should().Be("amqp091");
        publishSpan.GetTagItem(HareDiagnosticNames.RabbitMqRoutingKey).Should().Be("orders.new");
        publishSpan.GetTagItem(HareDiagnosticNames.MessagingMessageId).Should().Be("m-1");

        processSpan.DisplayName.Should().Be("process orders-q");
        processSpan.TraceId.Should().Be(publishSpan.TraceId);
        processSpan.ParentSpanId.Should().Be(publishSpan.SpanId);
        handlerActivity.SpanId.Should().Be(processSpan.SpanId);
    }

    [Fact(Timeout = Limits.Test)]
    public async Task RecordsErrorStatusWhenHandlerThrowsAsync()
    {
        var activities = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo =
                source => string.Equals(source.Name, HareDiagnosticNames.ActivitySourceName, StringComparison.Ordinal),
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => activities.Enqueue(activity),
        };
        ActivitySource.AddActivityListener(listener);

        var broker = new TestBroker();
        await using var client = broker.CreateClient();
        await using var consumer = await client.ConsumeAsync(
            new Amqp091ConsumerOptions
            {
                Queue = "err-q",
                ConsumerTag = "ct",
            },
            (
                _,
                _) => ValueTask.FromException(new InvalidOperationException("handler boom")));
        var subscription = await broker.WaitForSubscriptionAsync();
        subscription.Deliver(1, "bad");
        await broker.Connection.WaitForSettlementsAsync(1);

        var processSpan = activities.Single(a => a.Kind == ActivityKind.Consumer);
        processSpan.Status.Should().Be(ActivityStatusCode.Error);
        processSpan.GetTagItem(HareDiagnosticNames.ErrorType).Should().Be(typeof(InvalidOperationException).FullName);
    }
}
