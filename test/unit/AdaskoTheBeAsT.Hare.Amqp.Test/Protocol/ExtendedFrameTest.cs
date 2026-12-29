using System;
using System.Collections.Generic;
using System.Linq;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Protocol;

/// <summary>Verifies wire encoding and decoding for transactions, link recovery, and direct reply-to frames.</summary>
public sealed class ExtendedFrameTest
{
    [Fact]
    public void AttachDynamicDirectReplyToSourceRoundTrips()
    {
        var definition = new LinkDefinition
        {
            Name = "reply-link",
            IsReceiver = true,
            IsPreSettled = true,
            SourceAddress = null,
            SourceDurability = 0,
            SourceExpiryPolicy = "link-detach",
            SourceTimeout = 0,
            SourceDynamic = true,
            SourceCapabilities = ["rabbitmq:volatile-queue"],
        };

        var bytes = FrameBytes.Parse(FrameBytes.Encode(new AttachFrame(1, 2, definition, 0, 512)));
        var brokerFrame = Broker.BrokerFrame.Parse(bytes);
        var sourceFields = brokerFrame[5].AsDescribed().Value.AsList();

        brokerFrame[3].AsInt64().Should().Be(1, "direct reply-to uses snd-settle-mode=settled");
        brokerFrame[4].AsInt64().Should().Be(0, "rcv-settle-mode=first");
        sourceFields[0].IsNull.Should().BeTrue();
        sourceFields[1].AsInt64().Should().Be(0);
        sourceFields[2].AsString().Should().Be("link-detach");
        sourceFields[3].AsInt64().Should().Be(0);
        sourceFields[4].AsBoolean().Should().BeTrue();
        sourceFields[10].AsList().Select(v => v.AsString()).Should().Equal("rabbitmq:volatile-queue");

        var parsed = InboundFrame.Parse(bytes);
        var fields = FrameBytes.OpenFields(parsed.Body);
        var attach = AttachPerformative.Read(ref fields);
        attach.HasSource.Should().BeTrue();
        attach.SourceAddress.Should().BeNull();
        attach.SourceCapabilities.Should().Equal("rabbitmq:volatile-queue");
    }

    [Fact]
    public void AttachCoordinatorTargetRoundTrips()
    {
        var definition = new LinkDefinition
        {
            Name = "txn-link",
            IsReceiver = false,
            IsPreSettled = false,
            TargetIsCoordinator = true,
            TargetCapabilities = ["amqp:local-transactions"],
        };

        var bytes = FrameBytes.Parse(FrameBytes.Encode(new AttachFrame(1, 0, definition, 0, 512)));
        var brokerFrame = Broker.BrokerFrame.Parse(bytes);
        var targetDescribed = brokerFrame[6].AsDescribed();

        targetDescribed.Descriptor.AsUInt64().Should().Be(PerformativeCode.Coordinator);
        targetDescribed.Value.AsList()[0].AsList().Select(v => v.AsString()).Should().Equal("amqp:local-transactions");

        var parsed = InboundFrame.Parse(bytes);
        var fields = FrameBytes.OpenFields(parsed.Body);
        var attach = AttachPerformative.Read(ref fields);
        attach.HasTarget.Should().BeTrue();
        attach.IsCoordinatorTarget.Should().BeTrue();
        attach.TargetCapabilities.Should().Equal("amqp:local-transactions");
    }

    [Fact]
    public void AttachWithUnsettledMapAndIncompleteFlagRoundTrips()
    {
        var tag1 = new DeliveryTag([1, 2, 3, 4]);
        var tag2 = new DeliveryTag([5, 6, 7, 8]);
        var tag3 = new DeliveryTag([9, 10]);
        var definition = new LinkDefinition
        {
            Name = "durable-link",
            IsReceiver = false,
            TargetAddress = "/queues/orders",
            TargetDurability = 2,
            TargetExpiryPolicy = "never",
            Unsettled = new Dictionary<DeliveryTag, DeliveryState?>
            {
                [tag1] = null,
                [tag2] = DeliveryState.AcceptedState,
                [tag3] = DeliveryState.Received(sectionNumber: 0, sectionOffset: 256),
            },
            IncompleteUnsettled = true,
        };

        var bytes = FrameBytes.Parse(FrameBytes.Encode(new AttachFrame(1, 0, definition, 7, 1024)));
        var parsed = InboundFrame.Parse(bytes);
        var fields = FrameBytes.OpenFields(parsed.Body);
        var attach = AttachPerformative.Read(ref fields);

        attach.TargetAddress.Should().Be("/queues/orders");
        attach.TargetDurability.Should().Be(2u);
        attach.IncompleteUnsettled.Should().BeTrue();
        attach.Unsettled.Should().NotBeNull();
        attach.Unsettled!.Should().HaveCount(3);
        attach.Unsettled[tag1].Should().BeNull();
        attach.Unsettled[tag2]!.Kind.Should().Be(DeliveryStateKind.Accepted);
        attach.Unsettled[tag3]!.Kind.Should().Be(DeliveryStateKind.Received);
        attach.Unsettled[tag3]!.SectionOffset.Should().Be(256UL);
    }

    [Fact]
    public void DetachSuspendedRoundTripsClosedFalse()
    {
        var bytes = FrameBytes.Parse(FrameBytes.Encode(new DetachFrame(1, 3, closed: false)));
        var parsed = InboundFrame.Parse(bytes);
        var fields = FrameBytes.OpenFields(parsed.Body);
        var detach = DetachPerformative.Read(ref fields);

        detach.Handle.Should().Be(3u);
        detach.Closed.Should().BeFalse();
        detach.Error.Should().BeNull();
    }

    [Fact]
    public void MultiFrameTransactionalTransferWritesStateOnEveryFrame()
    {
        var body = Enumerable.Range(0, 900).Select(i => (byte)i).ToArray();
        var txnId = new byte[]
        {
            0xDE,
            0xAD,
            0xBE,
            0xEF,
        };
        var message = OutboundMessage.FromBody(body);
        var count = (int)TransferFrame.CountFrames(message.Length, 512, 0, txnId.Length, hasState: true);
        var bytes = FrameBytes.Parse(
            FrameBytes.Encode(
                new TransferFrame
                {
                    Channel = 1,
                    Handle = 0,
                    DeliveryId = 4,
                    IsSettled = false,
                    Message = message,
                    Offset = 0,
                    FrameCount = count,
                    MaxFrameSize = 512,
                    TransactionId = txnId,
                }));

        var frames = SplitFrames(bytes);
        frames.Should().HaveCount(count);
        frames.Should().OnlyContain(frame => frame.Bytes.Length <= 512);
        foreach (var frame in frames)
        {
            var state = frame[7].AsDescribed();
            state.Descriptor.AsUInt64().Should().Be(PerformativeCode.TransactionalState);
            state.Value.AsList()[0].AsBinary().ToArray().Should().Equal(txnId);
        }
    }

    [Fact]
    public void ResumedTransferAndEmptySettleOnlyTransferRoundTrip()
    {
        var tag = DeliveryTag.FromUInt64(42UL);
        var bytes = FrameBytes.Parse(
            FrameBytes.Encode(
                new TransferFrame
                {
                    Channel = 1,
                    Handle = 0,
                    DeliveryId = 9,
                    IsSettled = true,
                    Message = OutboundMessage.FromEncoded(ReadOnlyMemory<byte>.Empty),
                    Offset = 0,
                    FrameCount = 1,
                    MaxFrameSize = 512,
                    DeliveryTag = tag.Memory,
                    IsResumed = true,
                }));

        var parsed = InboundFrame.Parse(bytes);
        var fields = FrameBytes.OpenFields(parsed.Body);
        var transfer = TransferPerformative.Read(ref fields, out var decodedTag);

        transfer.DeliveryId.Should().Be(9u);
        transfer.IsSettled.Should().BeTrue();
        transfer.IsResumed.Should().BeTrue();
        transfer.HasMore.Should().BeFalse();
        decodedTag.ToArray().Should().Equal(tag.Span.ToArray());
    }

    [Fact]
    public void TransactionalDispositionFrameAndDeclaredDispositionRoundTrip()
    {
        var txnId = new byte[]
        {
            1,
            2,
            3,
            4,
        };
        var bytes = FrameBytes.Parse(
            FrameBytes.Encode(
                new TransactionalDispositionFrame(1, 7, SettleAction.Accept, annotations: null, txnId, 512)));
        var parsed = InboundFrame.Parse(bytes);
        var fields = FrameBytes.OpenFields(parsed.Body);
        var disposition = DispositionPerformative.Read(ref fields);

        disposition.IsFromReceiver.Should().BeTrue();
        disposition.First.Should().Be(7u);
        disposition.Last.Should().Be(7u);
        disposition.IsSettled.Should().BeFalse();
        disposition.Outcome.Should().Be(AmqpOutcome.Accepted);
        disposition.TransactionId.Should().Equal(txnId);

        var declaredBytes = Broker.BrokerFrame.Encode(
            1,
            PerformativeCode.Disposition,
            [true, 0u, AmqpValue.Null, true, Broker.BrokerFrame.Describe(PerformativeCode.Declared, txnId)]);
        var declaredFields = FrameBytes.OpenFields(InboundFrame.Parse(declaredBytes).Body);
        var declared = DispositionPerformative.Read(ref declaredFields);

        declared.DeclaredTransactionId.Should().Equal(txnId);
        declared.Outcome.Should().BeNull();
    }

    [Fact]
    public void DeclaredDispositionWithoutTxnIdIsRefused()
    {
        var malformed = Broker.BrokerFrame.Encode(
            1,
            PerformativeCode.Disposition,
            [true, 0u, AmqpValue.Null, true, Broker.BrokerFrame.Describe(PerformativeCode.Declared)]);

        var read = () =>
        {
            var fields = FrameBytes.OpenFields(InboundFrame.Parse(malformed).Body);
            return DispositionPerformative.Read(ref fields);
        };

        read.Should().Throw<HareProtocolException>().WithMessage("*txn-id*");
    }

    [Fact]
    public void DeliveryStatesAndDeliveryTagEqualityRoundTrip()
    {
        var states = new[]
        {
            DeliveryState.AcceptedState,
            DeliveryState.ReleasedState,
            DeliveryState.Rejected(new AmqpErrorInfo(ErrorCondition.TransactionRollback, "aborted", details: null)),
            DeliveryState.Modified(
                deliveryFailed: true,
                undeliverableHere: true,
                new AmqpMap
                {
                    ["x-k"] = 1,
                }),
            DeliveryState.Received(sectionNumber: 1, sectionOffset: 512),
            DeliveryState.Declared([0xAA, 0xBB]),
            DeliveryState.Transactional([0xCC], DeliveryState.AcceptedState),
        };

        using var writer = new PooledBufferWriter();
        foreach (var state in states)
        {
            writer.Reset();
            state.Write(writer);
            var reader = new AmqpReader(writer.WrittenSpan);
            var decoded = DeliveryState.Read(ref reader);
            decoded.Should().NotBeNull();
            decoded.Kind.Should().Be(state.Kind);
        }

        var left = new DeliveryTag([1, 2, 3]);
        var right = new DeliveryTag([1, 2, 3]);
        var different = new DeliveryTag([1, 2, 4]);
        (left == right).Should().BeTrue();
        (left != different).Should().BeTrue();
        left.GetHashCode().Should().Be(right.GetHashCode());
    }

    private static Broker.BrokerFrame[] SplitFrames(byte[] bytes)
    {
        var frames = new List<Broker.BrokerFrame>();
        while (bytes.Length > 0)
        {
            var length = System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(bytes);
            frames.Add(Broker.BrokerFrame.Parse(bytes[..length]));
            bytes = bytes[length..];
        }

        return [.. frames];
    }
}
