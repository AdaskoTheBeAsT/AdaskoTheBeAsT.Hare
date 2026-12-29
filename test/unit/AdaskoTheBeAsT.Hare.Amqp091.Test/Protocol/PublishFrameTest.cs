using System;
using System.Linq;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Protocol;

public sealed class PublishFrameTest
{
    private static readonly byte[] MethodAndHeaderOfAbc =
    [
        1, 0, 1, 0, 0, 0, 11,
        0, 60, 0, 40, 0, 0, 1, (byte)'e', 1, (byte)'k', 1,
        206,
        2, 0, 1, 0, 0, 0, 14,
        0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0,
        206,
    ];

    [Fact]
    public void WritesMethodHeaderAndBody() =>
        Encode("abc"u8.ToArray())
            .Should()
            .Equal(
            [
                .. MethodAndHeaderOfAbc,
                3, 0, 1, 0, 0, 0, 3, (byte)'a', (byte)'b', (byte)'c', 206,
            ]);

    [Fact]
    public void WritesNoBodyFrameForAnEmptyBody() => Encode([]).Should().HaveCount(MethodAndHeaderOfAbc.Length);

    [Theory]
    [InlineData(4088, 1)]
    [InlineData(4089, 2)]
    [InlineData(8176, 2)]
    [InlineData(10000, 3)]
    public void SplitsTheBodyAtTheFrameSize(
        int bodyLength,
        int expectedFrames)
    {
        var body = Enumerable.Range(0, bodyLength).Select(i => (byte)i).ToArray();

        var data = Encode(body).AsSpan(MethodAndHeaderOfAbc.Length);

        var frames = 0;
        byte[] received = [];
        while (!data.IsEmpty)
        {
            data[0].Should().Be(FrameTypes.Body);
            var length = (data[5] << 8) | data[6];
            (length + 8).Should().BeLessThanOrEqualTo(4096);
            data[length + 7].Should().Be(FrameTypes.End);
            received = [.. received, .. data.Slice(7, length)];
            data = data[(length + 8)..];
            frames++;
        }

        frames.Should().Be(expectedFrames);
        received.Should().Equal(body);
    }

    [Fact]
    public void RefusesPropertiesThatDoNotFitIntoOneFrame()
    {
        var properties = new Amqp091Properties
        {
            Headers = new AmqpMap
            {
                {
                    "a", new string('x', 4096)
                },
            },
        };

        FluentActions.Invoking(() => Encode([], properties)).Should().Throw<ArgumentException>();
    }

    [Fact]
    public void PublishBatchMatchesSequentialPublishFrames()
    {
        var largeBody = Enumerable.Range(0, 5000).Select(i => (byte)i).ToArray();
        Amqp091OutgoingMessage[] messages =
        [
            new(string.Empty, "q", ReadOnlyMemory<byte>.Empty),
            new("e", "k", "abc"u8.ToArray()),
            new(
                "e",
                "k2",
                "props"u8.ToArray(),
                new Amqp091Properties
                {
                    MessageId = "m1",
                },
                Mandatory: true),
            new("e", "big", largeBody, Mandatory: true),
        ];

        using var expected = new Core.Buffers.PooledBufferWriter();
        for (var i = 0; i < messages.Length; i++)
        {
            var seq = messages[i].Mandatory ? 10UL + (ulong)i : 0UL;
            new PublishFrame(1, in messages[i], seq, maxFrameSize: 4096).Write(expected);
        }

        using var actual = new Core.Buffers.PooledBufferWriter();
        new PublishBatchFrame(1, messages, firstSequence: 10UL, maxFrameSize: 4096).Write(actual);

        actual.WrittenSpan.ToArray().Should().Equal(expected.WrittenSpan.ToArray());
    }

    [Fact]
    public void SettleBatchMatchesSequentialSettleFrames()
    {
        ulong[] tags = [1, 2, 42, ulong.MaxValue];

        using var expected = new Core.Buffers.PooledBufferWriter();
        foreach (var tag in tags)
        {
            new SettleFrame(3, MethodIds.BasicAck, tag, multiple: false, requeue: false).Write(expected);
        }

        using var actual = new Core.Buffers.PooledBufferWriter();
        new SettleBatchFrame(3, tags).Write(actual);

        actual.WrittenSpan.ToArray().Should().Equal(expected.WrittenSpan.ToArray());
    }

    private static byte[] Encode(
        byte[] body,
        Amqp091Properties? properties = null) =>
        Wire.Encode(
            new PublishFrame(
                1,
                new Amqp091OutgoingMessage("e", "k", body, properties, Mandatory: true),
                sequence: 0,
                maxFrameSize: 4096));
}
