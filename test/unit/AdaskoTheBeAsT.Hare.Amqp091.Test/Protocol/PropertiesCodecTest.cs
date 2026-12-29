using System;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Protocol;

public sealed class PropertiesCodecTest
{
    [Fact]
    public void WritesAllPropertiesInTheOrderOfTheFlags()
    {
        var properties = new Amqp091Properties
        {
            ContentType = "a",
            ContentEncoding = "b",
            Headers = new AmqpMap
            {
                {
                    "h", true
                },
            },
            Persistent = true,
            Priority = 9,
            CorrelationId = "c",
            ReplyTo = "d",
            Expiration = "5",
            MessageId = "e",
            UnixTimestamp = 258,
            Type = "f",
            UserId = "g",
            AppId = "i",
            ClusterId = "j",
        };

        var data = Write(properties);

        byte[] expected =
        [
            0xFF, 0xFC,
            1, (byte)'a',
            1, (byte)'b',
            0, 0, 0, 4, 1, (byte)'h', (byte)'t', 1,
            2,
            9,
            1, (byte)'c',
            1, (byte)'d',
            1, (byte)'5',
            1, (byte)'e',
            0, 0, 0, 0, 0, 0, 1, 2,
            1, (byte)'f',
            1, (byte)'g',
            1, (byte)'i',
            1, (byte)'j',
        ];
        data.Should().Equal(expected);
        PropertiesCodec.Read(data)
            .Should()
            .BeEquivalentTo(
                properties,
                options => options.ComparingByValue<AmqpMap>());
    }

    [Fact]
    public void WritesOnlyFlagsForMissingProperties()
    {
        Write(properties: null).Should().Equal(0, 0);
        Write(new Amqp091Properties()).Should().Equal(0, 0);
        Write(
                new Amqp091Properties
                {
                    Priority = 0,
                })
            .Should()
            .Equal(0x08, 0, 0);
        PropertiesCodec.Read([0, 0]).Should().BeEquivalentTo(new Amqp091Properties());
    }

    [Fact]
    public void AddsAndRemovesTheSequenceHeader()
    {
        var own = new Amqp091Properties
        {
            Headers = new AmqpMap
            {
                {
                    PropertiesCodec.SequenceHeader, 99
                },
                {
                    "mine", 1
                },
            },
        };

        var data = Wire.Write(writer => PropertiesCodec.Write(writer, own, sequence: 7));
        var read = PropertiesCodec.Read(data, out var sequence);

        sequence.Should().Be(7);
        new AmqpMap
            {
                {
                    "mine", 1
                },
            }.Equals(read.Headers)
            .Should()
            .BeTrue();
        own.Headers.Count.Should().Be(2);

        var onlySequence = PropertiesCodec.Read(
            Wire.Write(writer => PropertiesCodec.Write(writer, properties: null, sequence: 8)),
            out sequence);
        sequence.Should().Be(8);
        onlySequence.Headers.Should().BeNull();
    }

    [Theory]
    [InlineData("80")]
    [InlineData("8000")]
    [InlineData("8000 05 61")]
    [InlineData("0001")]
    [InlineData("0002")]
    [InlineData("0040 00000000")]
    [InlineData("2000 00000005 01")]
    public void RefusesMalformedProperties(string hex)
    {
        var data = Convert.FromHexString(hex.Replace(" ", string.Empty, StringComparison.Ordinal));

        FluentActions.Invoking(() => PropertiesCodec.Read(data)).Should().Throw<HareProtocolException>();
    }

    private static byte[] Write(Amqp091Properties? properties) =>
        Wire.Write(writer => PropertiesCodec.Write(writer, properties, sequence: 0));
}
