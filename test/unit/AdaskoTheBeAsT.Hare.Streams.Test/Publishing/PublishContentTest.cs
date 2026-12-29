using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Streams.Publishing;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Publishing;

public sealed class PublishContentTest
{
    private static readonly StreamOutgoingMessage[] Messages =
    [
        new(ReadOnlyMemory<byte>.Empty),
        new(new byte[10]),
        new(new byte[1000]),
        new(new AmqpMessage(new byte[300])),
        new(
            new AmqpMessage
            {
                ValueBody = "text",
                ApplicationProperties = new AmqpMap
                {
                    ["a"] = 1,
                },
            }),
        new(new byte[5])
        {
            FilterValue = "f",
        },
    ];

    [Fact]
    public void TheMinimumLengthIsNeverMoreThanTheRealOne()
    {
        foreach (var message in Messages)
        {
            var content = new MessageContent(message);
            Check(content, PublishFrameLayout.FilterVersion);
            if (content.Supports(PublishFrameLayout.PlainVersion))
            {
                Check(content, PublishFrameLayout.PlainVersion);
            }
        }

        Check(
            new BatchContent<MessageBatch>(new MessageBatch(Messages.AsMemory(0, 5))),
            PublishFrameLayout.PlainVersion);
        Check(
            new EncodedContent(new byte[7], PublishFrameLayout.PlainVersion),
            PublishFrameLayout.PlainVersion);
    }

    [Fact]
    public void TheMinimumLengthContainsTheBodies()
    {
        ReadOnlyMemory<byte>[] bodies = [new byte[1000], new byte[2000]];

        new BatchContent<BodyBatch>(new BodyBatch(bodies)).GetMinimumLength().Should().BeGreaterThanOrEqualTo(3000);
        new MessageContent(new StreamOutgoingMessage(new AmqpMessage(bodies[0]))).GetMinimumLength()
            .Should()
            .BeGreaterThanOrEqualTo(1000);
    }

    [Fact]
    public void BodyBatchEncodesIdenticallyToMessageBatch()
    {
        ReadOnlyMemory<byte>[] bodies =
        [
            ReadOnlyMemory<byte>.Empty,
            new byte[10],
            new byte[255],
            new byte[256],
            new byte[1024],
        ];
        var messages = Array.ConvertAll(bodies, static body => new StreamOutgoingMessage(body));
        using var bodyWriter = new PooledBufferWriter(64);
        using var messageWriter = new PooledBufferWriter(64);

        new BatchContent<BodyBatch>(new BodyBatch(bodies)).Write(bodyWriter, PublishFrameLayout.PlainVersion);
        new BatchContent<MessageBatch>(new MessageBatch(messages)).Write(
            messageWriter,
            PublishFrameLayout.PlainVersion);

        bodyWriter.WrittenSpan.ToArray().Should().Equal(messageWriter.WrittenSpan.ToArray());
    }

    private static void Check<TContent>(
        TContent content,
        ushort version)
        where TContent : struct, IPublishContent
    {
        using var writer = new PooledBufferWriter(16);

        content.Write(writer, version);

        content.GetMinimumLength().Should().BeInRange(0, writer.WrittenCount);
    }
}
