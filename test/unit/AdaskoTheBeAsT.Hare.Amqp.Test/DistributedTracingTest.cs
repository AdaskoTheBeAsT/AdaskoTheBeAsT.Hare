using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Test.Broker;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

[Collection(nameof(AllocationGroup))]
public sealed class DistributedTracingTest
{
    private const int TestTimeout = 30_000;

    [Fact(Timeout = TestTimeout)]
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

        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("orders"),
            });

        await publisher.PublishAsync("hello"u8.ToArray());
        await publisher.DisposeAsync();

        var published = broker.Connection.Messages.Single();
        var wireMessage = AmqpMessageView.Parse(published.Encoded);
        wireMessage.TryGetApplicationProperty("traceparent"u8, out var traceParent).Should().BeTrue();
        traceParent.AsString().Should().NotBeNullOrEmpty();

        var handlerSeen = new TaskCompletionSource<Activity?>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("orders"),
            (
                _,
                _) =>
            {
                handlerSeen.TrySetResult(Activity.Current);
                return ValueTask.CompletedTask;
            });

        var delivered = new AmqpMessage(wireMessage.Body.ToArray())
        {
            ApplicationProperties = wireMessage.GetApplicationProperties(),
        };
        broker.Connection.Deliver(broker.Connection.GetLink("/queues/orders"), delivered);

        var handlerActivity = await handlerSeen.Task.WaitAsync(TimeSpan.FromSeconds(5));
        handlerActivity.Should().NotBeNull();
        await consumer.DisposeAsync();

        var recorded = activities.ToArray();
        var publishSpan = recorded.Single(a => a.Kind == ActivityKind.Producer);
        var processSpan = recorded.Single(a => a.Kind == ActivityKind.Consumer);

        publishSpan.DisplayName.Should().Be("publish /queues/orders");
        publishSpan.GetTagItem(HareDiagnosticNames.ProtocolTag).Should().Be("amqp");
        processSpan.DisplayName.Should().Be("process orders");
        processSpan.TraceId.Should().Be(publishSpan.TraceId);
        processSpan.ParentSpanId.Should().Be(publishSpan.SpanId);
        handlerActivity.SpanId.Should().Be(processSpan.SpanId);
    }

    [Fact(Timeout = TestTimeout)]
    public async Task RecordsBatchCountAndHandlerErrorsAsync()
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

        var broker = new FakeBroker(TestContext.Current.CancellationToken);
        await using var client = broker.CreateClient();
        await using var publisher = await client.CreatePublisherAsync(
            new AmqpPublisherOptions
            {
                Address = AmqpAddress.Queue("batch-q"),
            });

        await publisher.PublishBatchAsync([(ReadOnlyMemory<byte>)"a"u8.ToArray(), "b"u8.ToArray(), "c"u8.ToArray()]);
        await publisher.DisposeAsync();

        var batchSpan = activities.Single(a => a.Kind == ActivityKind.Producer);
        batchSpan.GetTagItem(HareDiagnosticNames.MessagingBatchCount).Should().Be(3);

        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = await client.ConsumeAsync(
            new AmqpConsumerOptions("batch-q"),
            (
                _,
                _) =>
            {
                failed.TrySetResult();
                return ValueTask.FromException(new InvalidOperationException("amqp fail"));
            });
        broker.Connection.Deliver(broker.Connection.GetLink("/queues/batch-q"), new AmqpMessage("x"u8.ToArray()));
        await failed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await consumer.DisposeAsync();

        var processSpan = activities.Single(a => a.Kind == ActivityKind.Consumer);
        processSpan.Status.Should().Be(ActivityStatusCode.Error);
        processSpan.GetTagItem(HareDiagnosticNames.ErrorType).Should().Be(typeof(InvalidOperationException).FullName);
    }
}
