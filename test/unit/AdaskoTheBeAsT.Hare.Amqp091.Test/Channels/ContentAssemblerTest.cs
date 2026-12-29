using System;
using System.Globalization;
using System.Linq;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Channels;

public sealed class ContentAssemblerTest
{
    private const int MaxMessageSize = 1000;

    private static readonly ContentMethod Method = new(ContentKind.Delivery)
    {
        DeliveryTag = 1,
    };

    [Theory]
    [InlineData(0, 100)]
    [InlineData(100, 100)]
    [InlineData(100, 30)]
    public void ReturnsTheReceiveBufferAfterTheLastRelease(
        int size,
        int partSize)
    {
        var assembler = new ContentAssembler(MaxMessageSize);
        var body = Enumerable.Range(0, size).Select(i => (byte)i).ToArray();
        var frames = Receive(Wire.Content(1, body, partSize: partSize));

        assembler.Begin(Method);
        InboundMessage message = default;
        for (var i = 0; i < frames.Length; i++)
        {
            assembler.IsIdle.Should().BeFalse();
            var isComplete = i == 0
                ? assembler.TryAddHeader(frames[i], out message)
                : assembler.TryAddBody(frames[i], out message);
            isComplete.Should().Be(i == frames.Length - 1);
        }

        assembler.IsIdle.Should().BeTrue();
        message.Method.DeliveryTag.Should().Be(1);
        message.Body.Memory.ToArray().Should().Equal(body);
        frames[0].Block.IsExclusive.Should().BeFalse();
        message.Release();
        frames.Should().OnlyContain(frame => frame.Block.IsExclusive);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void ReleasesAnIncompleteMessage(int frameCount)
    {
        var assembler = new ContentAssembler(MaxMessageSize);
        var frames = Receive(Wire.Content(1, new byte[100], partSize: 40));
        assembler.Begin(Method);
        assembler.TryAddHeader(frames[0], out _);
        foreach (var frame in frames[1..frameCount])
        {
            assembler.TryAddBody(frame, out _);
        }

        assembler.Reset();
        assembler.Reset();

        assembler.IsIdle.Should().BeTrue();
        frames.Should().OnlyContain(frame => frame.Block.IsExclusive);
    }

    [Fact]
    public void RefusesFramesInTheWrongOrder()
    {
        var assembler = new ContentAssembler(MaxMessageSize);
        var frames = Receive(Wire.Content(1, new byte[10]));

        assembler.Invoking(a => a.TryAddHeader(frames[0], out _)).Should().Throw<HareProtocolException>();
        assembler.Invoking(a => a.TryAddBody(frames[1], out _)).Should().Throw<HareProtocolException>();
        assembler.Begin(Method);
        assembler.Invoking(a => a.TryAddBody(frames[1], out _)).Should().Throw<HareProtocolException>();
        assembler.TryAddHeader(frames[0], out _);
        assembler.Invoking(a => a.TryAddHeader(frames[0], out _)).Should().Throw<HareProtocolException>();
    }

    [Fact]
    public void RefusesMoreThanTheDeclaredOrAllowedSize()
    {
        var assembler = new ContentAssembler(MaxMessageSize);
        var small = Receive(Wire.Content(1, new byte[10]));
        var large = Receive(Wire.Content(1, new byte[MaxMessageSize + 1]));

        assembler.Begin(Method);
        assembler.Invoking(a => a.TryAddHeader(large[0], out _))
            .Should()
            .Throw<HareProtocolException>()
            .WithMessage($"*{MaxMessageSize.ToString(CultureInfo.InvariantCulture)}*");
        assembler.TryAddHeader(small[0], out _);
        assembler.Invoking(a => a.TryAddBody(large[1], out _)).Should().Throw<HareProtocolException>();
    }

    /// <summary>Puts every frame into its own receive buffer, as if each had arrived alone.</summary>
    private static ReceivedFrame[] Receive(byte[] data)
    {
        var count = 0;
        var frames = new ReceivedFrame[100];
        while (data.Length > 0)
        {
            var reader = new WireReader(data.AsSpan(3));
            var length = (int)reader.ReadUInt32() + FrameTypes.Overhead;
            var block = ReceiveBlock.Rent(length + 5);
            data.AsSpan(0, length).CopyTo(block.GetSpan(5, length));
            frames[count++] = new ReceivedFrame(block, 5, length);
            data = data[length..];
        }

        return frames[..count];
    }
}
