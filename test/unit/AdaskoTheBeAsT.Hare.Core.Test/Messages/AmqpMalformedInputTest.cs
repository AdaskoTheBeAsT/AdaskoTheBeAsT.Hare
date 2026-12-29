using System;
using System.Linq;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Messages;

public sealed class AmqpMalformedInputTest
{
    [Theory]
    [InlineData("", "nothing")]
    [InlineData("3f", "an unknown format code")]
    [InlineData("70000001", "an integer that is cut off")]
    [InlineData("a10561", "a string longer than the input")]
    [InlineData("b1ffffffff61", "a string of 4 GB")]
    [InlineData("b17fffffff61", "a string of 2 GB")]
    [InlineData("c0ff0141", "a list longer than the input")]
    [InlineData("c002ff41", "more items than bytes")]
    [InlineData("d00000000500ffffff41", "more items than bytes in a wide list")]
    [InlineData("c1020141", "a key without a value")]
    [InlineData("c0030241a1", "an item that is cut off inside a list")]
    [InlineData("f00000000500ffffff43", "an array of 16 million elements in 9 bytes")]
    [InlineData("73ffffffff", "a character that does not exist")]
    [InlineData("00", "a descriptor without anything")]
    public void MalformedValuesAreProtocolErrors(
        string hex,
        string because)
    {
        var data = Convert.FromHexString(hex);

        FluentActions.Invoking(() => Codec.Decode(data)).Should().Throw<HareProtocolException>(because);
    }

    [Fact]
    public void NestedLengthsCannotLeaveTheirParent()
    {
        // The string says 4 bytes, but only 2 of them are inside the list.
        var data = Convert.FromHexString("c00501a1046162" + "6364");

        FluentActions.Invoking(() => Codec.Decode(data)).Should().Throw<HareProtocolException>();
    }

    [Fact]
    public void DeepNestingIsRefusedWithoutAStackOverflow()
    {
        var described = new byte[1_000_000];
        FluentActions.Invoking(() => Codec.Decode(described)).Should().Throw<HareProtocolException>();
        FluentActions.Invoking(() => AmqpMessageView.Parse(described)).Should().Throw<HareProtocolException>();

        AmqpValue nested = "x";
        for (var i = 0; i < 40; i++)
        {
            nested = AmqpValue.FromList(nested);
        }

        var lists = Codec.Encode(nested);
        FluentActions.Invoking(() => Codec.Decode(lists)).Should().Throw<HareProtocolException>();
    }

    [Fact]
    public void EveryPrefixOfAMessageIsRefusedOrIsAMessageItself()
    {
        var encoded = Codec.Encode(CreateMessage());
        for (var length = 0; length < encoded.Length; length++)
        {
            Probe(encoded[..length]);
        }

        FluentActions.Invoking(() => Codec.DecodeAll(encoded[..^1])).Should().Throw<HareProtocolException>();
    }

    [Fact]
    public void RandomInputNeverCausesAnotherException()
    {
        var random = new Random(4711);
        for (var i = 0; i < 100_000; i++)
        {
            var data = new byte[random.Next(1, 80)];
            random.NextBytes(data);
            data[0] = 0;
            if (data.Length > 2)
            {
                data[1] = 0x53;
                data[2] = (byte)random.Next(0x70, 0x79);
            }

            Probe(data);
        }
    }

    [Fact]
    public void ChangedMessagesNeverCauseAnotherException()
    {
        var random = new Random(815);
        var encoded = Codec.Encode(CreateMessage());
        for (var i = 0; i < 100_000; i++)
        {
            var data = encoded.ToArray();
            for (var change = random.Next(1, 4); change > 0; change--)
            {
                data[random.Next(data.Length)] = (byte)random.Next(256);
            }

            Probe(data);
        }
    }

    /// <summary>Decodes everything. Only a protocol error may come out.</summary>
    private static void Probe(byte[] data)
    {
        try
        {
            Codec.DecodeAll(data);
        }
        catch (HareProtocolException exception)
        {
            exception.Message.Should().NotBeEmpty();
        }
        catch (Exception exception)
        {
            throw new InvalidOperationException($"Input {Convert.ToHexStringLower(data)} was not handled.", exception);
        }
    }

    private static AmqpMessage CreateMessage() =>
        new()
        {
            Header = new AmqpHeader
            {
                Durable = true,
                TimeToLive = TimeSpan.FromSeconds(5),
            },
            DeliveryAnnotations = new AmqpMap
            {
                ["x-d"] = 1,
            },
            MessageAnnotations = new AmqpMap
            {
                ["x-m"] = AmqpValue.FromList(1, "2", 3.0),
            },
            Properties = new AmqpProperties
            {
                MessageId = Guid.NewGuid(),
                To = "/queues/q",
                CreationTime = DateTimeOffset.UnixEpoch,
                AbsoluteExpiryTime = DateTimeOffset.UnixEpoch,
                GroupSequence = 1,
            },
            ApplicationProperties = new AmqpMap
            {
                ["key"] = "value",
                ["n"] = AmqpValue.FromArray(1, 2, 3),
            },
            ValueBody = new AmqpMap
            {
                ["a"] = AmqpValue.FromSymbol("b"),
            },
        };
}
