using System;
using System.Linq;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Messages;

public sealed class AmqpMessageTest
{
    [Fact]
    public void AllSectionsRoundTrip()
    {
        var message = CreateFullMessage();

        var view = AmqpMessageView.Parse(Codec.Encode(message));

        view.Body.ToArray().Should().Equal(1, 2, 3);
        view.BodyKind.Should().Be(AmqpBodyKind.Data);
        view.GetHeader().Should().BeEquivalentTo(message.Header);
        var properties = view.GetProperties()!;
        properties.UserId.ToArray().Should().Equal(7);
        properties.Should().BeEquivalentTo(message.Properties, options => options.Excluding(p => p!.UserId));
        view.GetApplicationProperties()!.Equals(message.ApplicationProperties).Should().BeTrue();
        view.GetDeliveryAnnotations()!["x-delivery"].AsBoolean().Should().BeTrue();
        view.TryGetMessageAnnotation("x-stream-filter-value"u8, out var filter).Should().BeTrue();
        filter.AsString().Should().Be("invoices");
        view.TryGetApplicationProperty("count"u8, out var count).Should().BeTrue();
        count.AsInt64().Should().Be(5);
        view.TryGetApplicationProperty("missing"u8, out _).Should().BeFalse();
    }

    [Fact]
    public void AnnotationKeysAreSentAsSymbols()
    {
        var message = new AmqpMessage
        {
            MessageAnnotations = new AmqpMap
            {
                ["x-a"] = 1,
            },
        };

        var annotations = AmqpMessageView.Parse(Codec.Encode(message)).GetMessageAnnotations()!;

        annotations.Single().Key.Kind.Should().Be(AmqpValueKind.Symbol);
    }

    [Fact]
    public void AMessageWithoutSettingsIsOnlyItsBody()
    {
        Convert.ToHexStringLower(
                Codec.Encode(
                    new AmqpMessage(
                        new byte[]
                        {
                            0xab,
                        })))
            .Should()
            .Be("005375a001ab");
        Convert.ToHexStringLower(Codec.Encode(writer => AmqpMessage.WriteData(writer, [0xab])))
            .Should()
            .Be("005375a001ab");
        var view = AmqpMessageView.Parse(Convert.FromHexString("005375a001ab"));
        view.GetHeader().Should().BeNull();
        view.GetProperties().Should().BeNull();
        view.GetApplicationProperties().Should().BeNull();
    }

    [Fact]
    public void SettingOneBodyReplacesTheOther()
    {
        var message = new AmqpMessage(
            new byte[]
            {
                1,
            })
        {
            ValueBody = "text",
        };
        message.Body.IsEmpty.Should().BeTrue();
        AmqpMessageView.Parse(Codec.Encode(message)).ValueBody.AsString().Should().Be("text");

        message.Body = new byte[]
        {
            2,
        };
        message.ValueBody.IsNull.Should().BeTrue();
        AmqpMessageView.Parse(Codec.Encode(message)).Body.ToArray().Should().Equal(2);
    }

    [Fact]
    public void SymbolicDescriptorsAreUnderstood()
    {
        var encoded = Codec.Encode(writer =>
        {
            WriteSymbolicDescriptor(writer, "amqp:application-properties:map");
            AmqpWriter.WriteMap(
                writer,
                new AmqpMap
                {
                    ["a"] = 1,
                });
            WriteSymbolicDescriptor(writer, "amqp:data:binary");
            AmqpWriter.WriteBinary(writer, [5]);
        });

        var view = AmqpMessageView.Parse(encoded);

        view.Body.ToArray().Should().Equal(5);
        view.GetApplicationProperties()!["a"].AsInt64().Should().Be(1);
    }

    [Fact]
    public void SeveralDataSectionsAreJoined()
    {
        var encoded = Codec.Encode(writer =>
        {
            AmqpMessage.WriteData(writer, [1, 2]);
            AmqpMessage.WriteData(writer, []);
            AmqpMessage.WriteData(writer, new byte[300]);
        });

        var body = AmqpMessageView.Parse(encoded).Body.ToArray();

        body.Should().HaveCount(302);
        body[..2].Should().Equal(1, 2);
    }

    [Fact]
    public void SequenceBodiesAreReturnedAsLists()
    {
        var encoded = Codec.Encode(writer =>
        {
            AmqpWriter.WriteDescriptor(writer, AmqpDescriptors.Sequence);
            AmqpWriter.WriteValue(writer, AmqpValue.FromList(1, 2));
            AmqpWriter.WriteDescriptor(writer, AmqpDescriptors.Sequence);
            AmqpWriter.WriteValue(writer, AmqpValue.FromList("three"));
        });

        var view = AmqpMessageView.Parse(encoded);

        view.BodyKind.Should().Be(AmqpBodyKind.Sequence);
        view.GetSequences().Select(s => s.Count).Should().Equal(2, 1);
        view.Body.IsEmpty.Should().BeTrue();
    }

    [Fact]
    public void TimestampsOutsideTheRangeOfDotNetAreLimited()
    {
        AmqpValue.FromUnixMilliseconds(long.MaxValue).AsTimestamp().Should().Be(DateTimeOffset.MaxValue);
        AmqpValue.FromUnixMilliseconds(long.MinValue).AsTimestamp().Should().Be(DateTimeOffset.MinValue);
        AmqpValue.FromUnixMilliseconds(long.MaxValue).AsUnixMilliseconds().Should().Be(long.MaxValue);
    }

    [Fact(
        Skip = AllocationMeter.SkipReason,
        SkipUnless = nameof(AllocationMeter.IsReleaseBuild),
        SkipType = typeof(AllocationMeter))]
    public void EncodingAndFindingABodyDoNotAllocate()
    {
        using var writer = new PooledBufferWriter();
        var body = new byte[100];
        var total = 0;

        var bytes = AllocationMeter.Measure(
            () =>
            {
                writer.Reset();
                AmqpMessage.WriteData(writer, body);
                var view = AmqpMessageView.Parse(writer.WrittenMemory);
                view.TryGetApplicationProperty("none"u8, out _);
                total += view.Body.Length;
            },
            warmup: 1000,
            runs: 1000);

        bytes.Should().Be(0);
        total.Should().BePositive();
    }

    private static void WriteSymbolicDescriptor(
        PooledBufferWriter writer,
        string name)
    {
        writer.WriteByte(0);
        AmqpWriter.WriteSymbol(writer, name);
    }

    private static AmqpMessage CreateFullMessage() =>
        new(
            new byte[]
            {
                1,
                2,
                3,
            })
        {
            Header = new AmqpHeader
            {
                Durable = true,
                Priority = 9,
                TimeToLive = TimeSpan.FromSeconds(30),
                FirstAcquirer = true,
                DeliveryCount = 2,
            },
            DeliveryAnnotations = new AmqpMap
            {
                ["x-delivery"] = true,
            },
            MessageAnnotations = new AmqpMap
            {
                ["x-stream-filter-value"] = "invoices",
            },
            Properties = new AmqpProperties
            {
                MessageId = "id",
                UserId = new byte[]
                {
                    7,
                },
                To = "to",
                Subject = "subject",
                ReplyTo = "reply",
                CorrelationId = 42UL,
                ContentType = "application/json",
                ContentEncoding = "gzip",
                AbsoluteExpiryTime = DateTimeOffset.UnixEpoch.AddDays(2),
                CreationTime = DateTimeOffset.UnixEpoch.AddDays(1),
                GroupId = "group",
                GroupSequence = 3,
                ReplyToGroupId = "other",
            },
            ApplicationProperties = new AmqpMap
            {
                ["tenant"] = "a",
                ["count"] = 5,
            },
        };
}
