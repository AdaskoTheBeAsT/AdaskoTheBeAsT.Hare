using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test;

[Collection(nameof(AllocationGroup))]
public sealed class DistributedTracingTest
{
    [Fact(Timeout = Limits.Test)]
    public async Task PropagatesTraceContextFromStreamPublishToConsumerHandlerAsync()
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
        await using var producer = await client.CreateProducerAsync(new StreamProducerOptions("events"));

        await producer.PublishAsync("hello"u8.ToArray());

        // Publish frame v1 body layout: [publisherId:1][count:4][publishingId:8][msgLen:4][amqpMessage:msgLen]
        var publishFrame = broker.Connections.ElementAt(1).Get(StreamCommandKey.Publish).Single();
        var msgLength = (int)BinaryPrimitives.ReadUInt32BigEndian(publishFrame.Body.AsSpan(13, 4));
        var wireMessageBytes = publishFrame.Body.AsSpan(17, msgLength).ToArray();
        var parsed = AmqpMessageView.Parse(wireMessageBytes);
        parsed.TryGetApplicationProperty("traceparent"u8, out var traceParent).Should().BeTrue();
        traceParent.AsString().Should().NotBeNullOrEmpty();

        var handlerSeen = new TaskCompletionSource<Activity?>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = await client.ConsumeAsync(
            new StreamConsumerOptions("events")
            {
                Offset = StreamOffset.First,
            },
            (
                _,
                _) =>
            {
                handlerSeen.TrySetResult(Activity.Current);
                return ValueTask.CompletedTask;
            });

        var consumerPeer = broker.Connections.Last();
        consumerPeer.Deliver(0, TestChunk.OfEntries(0, 1, TestChunk.Entry(wireMessageBytes)));

        var handlerActivity = await handlerSeen.Task.WaitAsync(TimeSpan.FromSeconds(5));
        handlerActivity.Should().NotBeNull();
        await consumer.DisposeAsync();

        var recorded = activities.ToArray();
        var publishSpan = recorded.Single(a => a.Kind == ActivityKind.Producer);
        var processSpan = recorded.Single(a => a.Kind == ActivityKind.Consumer);

        publishSpan.DisplayName.Should().Be("publish events");
        publishSpan.GetTagItem(HareDiagnosticNames.ProtocolTag).Should().Be("streams");
        processSpan.DisplayName.Should().Be("process events");
        processSpan.TraceId.Should().Be(publishSpan.TraceId);
        processSpan.ParentSpanId.Should().Be(publishSpan.SpanId);
        handlerActivity.SpanId.Should().Be(processSpan.SpanId);
    }
}
