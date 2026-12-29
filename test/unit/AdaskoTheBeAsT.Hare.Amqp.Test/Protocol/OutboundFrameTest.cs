using System;
using System.Linq;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Protocol;

/// <summary>Compares frames with bytes that were written by hand from the specification.</summary>
public sealed class OutboundFrameTest
{
    private const string Range7To7 = "41 7000000007 7000000007 41";

    [Fact]
    public void ProtocolHeaders()
    {
        FrameBytes.Encode(new ProtocolHeaderFrame(ProtocolId.Sasl)).Should().Be("414d515003010000");
        FrameBytes.Encode(new ProtocolHeaderFrame(ProtocolId.Amqp)).Should().Be("414d515000010000");
    }

    [Fact]
    public void FramesWithoutFields()
    {
        FrameBytes.Encode(default(EmptyFrame)).Should().Be("0000000802000000");
        FrameBytes.Encode(new EndFrame(1)).Should().Be("0000000c0200000100531745");
        FrameBytes.Encode(default(CloseFrame)).Should().Be("0000000c0200000000531845");
    }

    [Fact]
    public void SaslInit() =>
        FrameBytes.Encode(new SaslInitFrame("PLAIN", [0, 0x75, 0, 0x70], "h"))
            .Should()
            .Be(
                FrameBytes.Join(
                    "00000024 02010000 005341 d0 00000014 00000003 a305504c41494e a00400750070 a10168"));

    [Fact]
    public void Open()
    {
        var frame = new OpenFrame
        {
            ContainerId = "c",
            Hostname = "vhost:/",
            MaxFrameSize = 512,
            ChannelMax = 1023,
            IdleTimeoutMilliseconds = 60_000,
            Properties = new AmqpMap
            {
                ["a"] = "b",
            },
        };

        FrameBytes.Encode(frame)
            .Should()
            .Be(
                FrameBytes.Join(
                    "00000040 02000000 005310 d0 00000030 0000000a a10163 a10776686f73743a2f 7000000200 6003ff 700000ea60 "
                    + "40404040 d1 0000000a 00000002 a30161 a10162"));
    }

    [Fact]
    public void Begin()
    {
        var frame = new BeginFrame
        {
            Channel = 1,
            NextOutgoingId = 0,
            IncomingWindow = 2048,
            OutgoingWindow = int.MaxValue,
            HandleMax = 0,
        };

        FrameBytes.Encode(frame)
            .Should()
            .Be(
                FrameBytes.Join(
                    "00000021 02000001 005311 d0 00000011 00000005 40 43 7000000800 707fffffff 43"));
    }

    [Fact]
    public void AttachOfASender()
    {
        var definition = new LinkDefinition
        {
            Name = "n",
            IsReceiver = false,
            TargetAddress = "/queues/q",
        };

        FrameBytes.Encode(new AttachFrame(1, 0, definition, 5, 512))
            .Should()
            .Be(
                FrameBytes.Join(
                    "00000050 02000001 005312 d0 00000040 0000000e a1016e 43 42 5000 5000 "
                    + "005328 d0 0000000c 00000008 4040404040404040 "
                    + "005329 d0 0000000f 00000001 a1092f7175657565732f71 "
                    + "4040 5205 404040 40"));
    }

    [Fact]
    public void AttachOfAReceiver()
    {
        var definition = new LinkDefinition
        {
            Name = "n",
            IsReceiver = true,
            IsPreSettled = true,
            SourceAddress = "/q",
            Filter = new AmqpMap
            {
                ["f"] = AmqpValue.FromDescribed(new AmqpDescribed(AmqpValue.FromSymbol("f"), value: true)),
            },
            Properties = new AmqpMap
            {
                ["p"] = 1,
            },
        };

        FrameBytes.Encode(new AttachFrame(1, 1, definition, 5, 512))
            .Should()
            .Be(
                FrameBytes.Join(
                    "00000066 02000001 005312 d0 00000056 0000000e a1016e 5201 41 5001 5000 "
                    + "005328 d0 0000001f 00000008 a1022f71 404040404040 d1 0000000c 00000002 a30166 00a30166 41 "
                    + "005329 d0 00000005 00000001 40 "
                    + "4040 40 404040 d1 00000009 00000002 a30170 5401"));
    }

    [Fact]
    public void AttachThatDoesNotFitIntoAFrameIsRefused()
    {
        var definition = new LinkDefinition
        {
            Name = "n",
            IsReceiver = true,
            Filter = new AmqpMap
            {
                ["f"] = new string('x', 600),
            },
        };

        var encode = () => FrameBytes.Encode(new AttachFrame(1, 1, definition, 5, 512));

        encode.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void FlowOfASession() =>
        FrameBytes.Encode(CreateFlow(handle: null))
            .Should()
            .Be(
                FrameBytes.Join(
                    "00000022 02000001 005313 d0 00000012 00000004 5201 7000000800 5202 707fffffff"));

    [Fact]
    public void FlowOfALink() =>
        FrameBytes.Encode(CreateFlow(handle: 0))
            .Should()
            .Be(
                FrameBytes.Join(
                    "00000027 02000001 005313 d0 00000017 00000007 5201 7000000800 5202 707fffffff 43 5203 5264"));

    [Fact]
    public void Detach() =>
        FrameBytes.Encode(new DetachFrame(1, 0))
            .Should()
            .Be(
                FrameBytes.Join(
                    "00000016 02000001 005316 d0 00000006 00000002 43 41"));

    [Fact]
    public void TransferOfAShortBody() =>
        FrameBytes.Encode(CreateTransfer("hi"u8.ToArray(), frameCount: 1))
            .Should()
            .Be(
                FrameBytes.Join(
                    "00000021 02000001 005314 c0 0d 06 43 5207 a00400000007 43 42 42 005375 a002 6869"));

    [Fact]
    public void TransferOfALongBodyIsSplit()
    {
        var body = Enumerable.Range(0, 1000).Select(i => (byte)i).ToArray();
        var length = 8 + body.Length;
        var count = (int)TransferFrame.CountFrames(length, 512);

        var bytes = FrameBytes.Parse(FrameBytes.Encode(CreateTransfer(body, count)));

        count.Should().Be(3);
        var frames = SplitFrames(bytes);
        frames.Should().HaveCount(3);
        frames.Should().OnlyContain(frame => frame.Bytes.Length <= 512);
        frames.Select(frame => frame[5].AsBoolean()).Should().Equal(true, true, false);
        frames.Select(frame => frame[1].IsNull).Should().Equal(false, true, true);
        frames.SelectMany(frame => frame.Payload)
            .Should()
            .Equal(
                [0x00, 0x53, 0x75, 0xb0, 0x00, 0x00, 0x03, 0xe8, .. body]);
    }

    [Theory]
    [InlineData(SettleAction.Accept, "0000001e", "11", "00532445")]
    [InlineData(SettleAction.Discard, "0000001e", "11", "00532545")]
    [InlineData(SettleAction.Release, "0000001e", "11", "00532645")]
    [InlineData(SettleAction.Fail, "00000022", "15", "005327c003024142")]
    public void Disposition(
        object action,
        string frameLength,
        string listLength,
        string state) =>
        FrameBytes.Encode(new DispositionFrame(this, 1, 7, (SettleAction)action, annotations: null, 512))
            .Should()
            .Be(FrameBytes.Join($"{frameLength} 02000001 005315 c0 {listLength} 05 {Range7To7} {state}"));

    [Fact]
    public void DispositionWithAnnotations()
    {
        var annotations = new AmqpMap
        {
            ["x-a"] = 1,
        };

        FrameBytes.Encode(new DispositionFrame(this, 1, 7, SettleAction.Discard, annotations, 512))
            .Should()
            .Be(
                FrameBytes.Join(
                    $"0000003e 02000001 005315 d0 0000002e 00000005 {Range7To7} "
                    + "005327 d0 00000016 00000003 41 41 d1 0000000b 00000002 a303782d61 5401"));
    }

    [Fact]
    public void AnswerToAnUnsettledOutcome() =>
        FrameBytes.Encode(new SettledFrame(1, 1, 3))
            .Should()
            .Be(
                FrameBytes.Join(
                    "0000001a 02000001 005315 d0 0000000a 00000004 42 5201 5203 41"));

    [Fact]
    public void NeighborsWithTheSameOutcomeShareADisposition()
    {
        using var writer = new PooledBufferWriter();
        Create(uint.MaxValue).Write(writer);

        Create(0).TryAppend(writer, 0).Should().BeTrue();
        Create(uint.MaxValue - 1).TryAppend(writer, 0).Should().BeTrue();
        Create(2).TryAppend(writer, 0).Should().BeFalse("1 is missing");
        Create(1, SettleAction.Discard).TryAppend(writer, 0).Should().BeFalse("the outcome differs");
        Create(
                1,
                annotations: new AmqpMap
                {
                    ["x-a"] = 1,
                })
            .TryAppend(writer, 0)
            .Should()
            .BeFalse("it has annotations");

        Convert.ToHexStringLower(writer.WrittenSpan)
            .Should()
            .Be(
                FrameBytes.Join(
                    "0000001e 02000001 005315 c0 11 05 41 70fffffffe 7000000000 41 00532445"));
    }

    [Fact]
    public void FrameWithAnnotationsIsNotExtended()
    {
        using var writer = new PooledBufferWriter();
        Create(
                1,
                annotations: new AmqpMap
                {
                    ["x-a"] = 1,
                })
            .Write(writer);

        Create(2).TryAppend(writer, 0).Should().BeFalse();
    }

    [Fact]
    public void RangesWithTheSameOutcomeShareADisposition()
    {
        using var writer = new PooledBufferWriter();
        new DispositionFrame(this, 1, uint.MaxValue - 1, uint.MaxValue, SettleAction.Accept, annotations: null, 512)
            .Write(writer);

        new DispositionFrame(this, 1, 0, 3, SettleAction.Accept, annotations: null, 512)
            .TryAppend(writer, 0)
            .Should()
            .BeTrue();
        new DispositionFrame(this, 1, uint.MaxValue - 4, uint.MaxValue - 2, SettleAction.Accept, annotations: null, 512)
            .TryAppend(writer, 0)
            .Should()
            .BeTrue();
        new DispositionFrame(this, 1, 5, 6, SettleAction.Accept, annotations: null, 512)
            .TryAppend(writer, 0)
            .Should()
            .BeFalse("4 is missing");

        Convert.ToHexStringLower(writer.WrittenSpan)
            .Should()
            .Be(
                FrameBytes.Join(
                    "0000001e 02000001 005315 c0 11 05 41 70fffffffb 7000000003 41 00532445"));
    }

    [Fact]
    public void TransferBatchMatchesSequentialTransferFrames()
    {
        ReadOnlyMemory<byte>[] bodies =
        [
            ReadOnlyMemory<byte>.Empty,
            "hi"u8.ToArray(),
            Enumerable.Range(0, 300).Select(i => (byte)i).ToArray(),
        ];

        using var expected = new PooledBufferWriter();
        for (var i = 0; i < bodies.Length; i++)
        {
            new TransferFrame
            {
                Channel = 1,
                Handle = 2,
                DeliveryId = 254u + (uint)i,
                IsSettled = false,
                Message = OutboundMessage.FromBody(bodies[i]),
                Offset = 0,
                FrameCount = 1,
                MaxFrameSize = 512,
            }.Write(expected);
        }

        using var actualBodies = new PooledBufferWriter();
        new TransferBatchFrame<BodyMessageBatch>(
            channel: 1,
            handle: 2,
            firstDeliveryId: 254u,
            isSettled: false,
            batch: new BodyMessageBatch(bodies, start: 0, count: bodies.Length),
            start: 0,
            count: bodies.Length,
            maxTotalLength: 512 * bodies.Length).Write(actualBodies);
        actualBodies.WrittenSpan.ToArray().Should().Equal(expected.WrittenSpan.ToArray());

        using var encoded = new PooledBufferWriter();
        Span<int> offsets = stackalloc int[bodies.Length + 1];
        offsets[0] = 0;
        for (var i = 0; i < bodies.Length; i++)
        {
            new AmqpMessage(bodies[i]).Write(encoded);
            offsets[i + 1] = encoded.WrittenCount;
        }

        using var actualEncoded = new PooledBufferWriter();
        new TransferBatchFrame<EncodedMessageBatch>(
            channel: 1,
            handle: 2,
            firstDeliveryId: 254u,
            isSettled: false,
            batch: new EncodedMessageBatch(encoded.WrittenMemory, offsets),
            start: 0,
            count: bodies.Length,
            maxTotalLength: 512 * bodies.Length).Write(actualEncoded);
        actualEncoded.WrittenSpan.ToArray().Should().Equal(expected.WrittenSpan.ToArray());
    }

    private static FlowFrame CreateFlow(uint? handle) =>
        new()
        {
            Channel = 1,
            NextIncomingId = 1,
            IncomingWindow = 2048,
            NextOutgoingId = 2,
            OutgoingWindow = int.MaxValue,
            Handle = handle,
            DeliveryCount = 3,
            LinkCredit = 100,
        };

    private static TransferFrame CreateTransfer(
        byte[] body,
        int frameCount) =>
        new()
        {
            Channel = 1,
            Handle = 0,
            DeliveryId = 7,
            IsSettled = false,
            Message = OutboundMessage.FromBody(body),
            Offset = 0,
            FrameCount = frameCount,
            MaxFrameSize = 512,
        };

    private static Broker.BrokerFrame[] SplitFrames(byte[] bytes)
    {
        var frames = new System.Collections.Generic.List<Broker.BrokerFrame>();
        while (bytes.Length > 0)
        {
            var length = System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(bytes);
            frames.Add(Broker.BrokerFrame.Parse(bytes[..length]));
            bytes = bytes[length..];
        }

        return [.. frames];
    }

    private DispositionFrame Create(
        uint id,
        SettleAction action = SettleAction.Accept,
        AmqpMap? annotations = null) =>
        new(this, 1, id, action, annotations, 512);
}
