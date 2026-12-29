using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Diagnostics;

public sealed class HareTracingTest
{
    [Fact]
    public void PublishAndProcessSpansCarryOpenTelemetryAttributesAndLinkViaW3CContext()
    {
        var stopped = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo =
                source => string.Equals(source.Name, HareDiagnosticNames.ActivitySourceName, StringComparison.Ordinal),
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => stopped.Enqueue(activity),
        };
        ActivitySource.AddActivityListener(listener);

        HareTracing.HasListeners.Should().BeTrue();

        var originalMessage = new AmqpMessage("payload"u8.ToArray())
        {
            Properties = new AmqpProperties
            {
                MessageId = "msg-42",
                CorrelationId = "corr-99",
            },
            ApplicationProperties = new AmqpMap
            {
                ["app"] = "billing",
            },
        };

        ActivityTraceId publishTraceId;
        ActivitySpanId publishSpanId;
        byte[] encoded;

        using (var publish = HareTracing.StartPublish(
                   "amqp",
                   "/queues/orders",
                   routingKey: "orders.created",
                   bodySize: 7,
                   batchCount: null,
                   messageId: "msg-42",
                   conversationId: "corr-99"))
        {
            publish.Should().NotBeNull();
            publish.TraceStateString = "vendor=value";
            publishTraceId = publish.TraceId;
            publishSpanId = publish.SpanId;

            var traced = HareTracing.WithTraceContext(publish, originalMessage);
            originalMessage.ApplicationProperties.TryGetValue(HareDiagnosticNames.TraceParentHeader, out _)
                .Should()
                .BeFalse();
            traced.ApplicationProperties!["app"].AsString().Should().Be("billing");

            using var writer = new PooledBufferWriter();
            traced.Write(writer);
            encoded = writer.WrittenSpan.ToArray();
        }

        var view = AmqpMessageView.Parse(encoded);
        var extracted = HareTracing.ExtractTraceContext(in view);
        extracted.TraceId.Should().Be(publishTraceId);
        extracted.SpanId.Should().Be(publishSpanId);
        extracted.TraceState.Should().Be("vendor=value");

        using (var process = HareTracing.StartProcess(
                   "amqp",
                   "orders",
                   extracted,
                   routingKey: "orders.created",
                   bodySize: 7,
                   messageId: "msg-42",
                   conversationId: "corr-99"))
        {
            process.Should().NotBeNull();
            process.TraceId.Should().Be(publishTraceId);
            process.ParentSpanId.Should().Be(publishSpanId);
            HareTracing.RecordError(process, new InvalidOperationException("boom"));
        }

        var activities = stopped.ToArray();
        activities.Should().HaveCount(2);

        var pubSpan = activities[0];
        pubSpan.DisplayName.Should().Be("publish /queues/orders");
        pubSpan.Kind.Should().Be(ActivityKind.Producer);
        pubSpan.GetTagItem(HareDiagnosticNames.MessagingSystem).Should().Be("rabbitmq");
        pubSpan.GetTagItem(HareDiagnosticNames.MessagingOperationName).Should().Be("publish");
        pubSpan.GetTagItem(HareDiagnosticNames.MessagingOperationType).Should().Be("send");
        pubSpan.GetTagItem(HareDiagnosticNames.ProtocolTag).Should().Be("amqp");
        pubSpan.GetTagItem(HareDiagnosticNames.MessagingDestinationName).Should().Be("/queues/orders");
        pubSpan.GetTagItem(HareDiagnosticNames.RabbitMqRoutingKey).Should().Be("orders.created");
        pubSpan.GetTagItem(HareDiagnosticNames.MessagingBodySize).Should().Be(7);
        pubSpan.GetTagItem(HareDiagnosticNames.MessagingMessageId).Should().Be("msg-42");
        pubSpan.GetTagItem(HareDiagnosticNames.MessagingConversationId).Should().Be("corr-99");

        var procSpan = activities[1];
        procSpan.DisplayName.Should().Be("process orders");
        procSpan.Kind.Should().Be(ActivityKind.Consumer);
        procSpan.Status.Should().Be(ActivityStatusCode.Error);
        procSpan.StatusDescription.Should().Be("boom");
        procSpan.GetTagItem(HareDiagnosticNames.ErrorType).Should().Be(typeof(InvalidOperationException).FullName);
    }

    [Fact]
    public void ExtractsW3CContextFromBinaryEncodedHeaders()
    {
        const string traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        var map = new AmqpMap
        {
            [HareDiagnosticNames.TraceParentHeader] = AmqpValue.FromBinary(Encoding.UTF8.GetBytes(traceParent)),
            [HareDiagnosticNames.TraceStateHeader] = AmqpValue.FromBinary("rojo=00f067aa0ba902b7"u8.ToArray()),
        };

        var context = HareTracing.ExtractTraceContext(map);

        context.TraceId.ToString().Should().Be("4bf92f3577b34da6a3ce929d0e0e4736");
        context.SpanId.ToString().Should().Be("00f067aa0ba902b7");
        context.TraceState.Should().Be("rojo=00f067aa0ba902b7");
    }
}
