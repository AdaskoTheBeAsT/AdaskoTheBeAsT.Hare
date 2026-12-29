using System;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Protocol;

public sealed class FieldTableTest
{
    [Fact]
    public void WritesEachTypeWithTheTagOfTheErrata()
    {
        WriteValue(AmqpValue.FromBoolean(value: true)).Should().Equal((byte)'t', 1);
        WriteValue((sbyte)-2).Should().Equal((byte)'b', 0xFE);
        WriteValue((byte)200).Should().Equal((byte)'B', 200);
        WriteValue((short)-2).Should().Equal((byte)'s', 0xFF, 0xFE);
        WriteValue((ushort)258).Should().Equal((byte)'u', 1, 2);
        WriteValue(-2).Should().Equal((byte)'I', 0xFF, 0xFF, 0xFF, 0xFE);
        WriteValue(258u).Should().Equal((byte)'i', 0, 0, 1, 2);
        WriteValue(258L).Should().Equal((byte)'l', 0, 0, 0, 0, 0, 0, 1, 2);
        WriteValue(258UL).Should().Equal((byte)'l', 0, 0, 0, 0, 0, 0, 1, 2);
        WriteValue(1.5f).Should().Equal((byte)'f', 0x3F, 0xC0, 0, 0);
        WriteValue(1.5d).Should().Equal((byte)'d', 0x3F, 0xF8, 0, 0, 0, 0, 0, 0);
        WriteValue(1.5m).Should().Equal((byte)'D', 1, 0, 0, 0, 15);
        WriteValue("ab").Should().Equal((byte)'S', 0, 0, 0, 2, (byte)'a', (byte)'b');
        WriteValue(
                new byte[]
                {
                    7,
                    8,
                })
            .Should()
            .Equal((byte)'x', 0, 0, 0, 2, 7, 8);
        WriteValue(DateTimeOffset.FromUnixTimeSeconds(258)).Should().Equal((byte)'T', 0, 0, 0, 0, 0, 0, 1, 2);
        WriteValue(AmqpValue.Null).Should().Equal((byte)'V');
        WriteValue(AmqpValue.FromList(true, AmqpValue.Null))
            .Should()
            .Equal((byte)'A', 0, 0, 0, 3, (byte)'t', 1, (byte)'V');
        WriteValue(
                new AmqpMap
                {
                    {
                        "k", false
                    },
                })
            .Should()
            .Equal((byte)'F', 0, 0, 0, 4, 1, (byte)'k', (byte)'t', 0);
    }

    [Fact]
    public void ReadsWhatItWrites()
    {
        var table = new AmqpMap
        {
            {
                "bool", true
            },
            {
                "sbyte", (sbyte)-5
            },
            {
                "byte", (byte)5
            },
            {
                "short", short.MinValue
            },
            {
                "ushort", ushort.MaxValue
            },
            {
                "int", int.MinValue
            },
            {
                "uint", uint.MaxValue
            },
            {
                "long", long.MinValue
            },
            {
                "float", 0.1f
            },
            {
                "double", -0.1d
            },
            {
                "decimal", -12.345m
            },
            {
                "string", "zażółć"
            },
            {
                "bytes", new byte[]
                {
                    1,
                    2,
                    3,
                }
            },
            {
                "time", DateTimeOffset.FromUnixTimeSeconds(1_700_000_000)
            },
            {
                "null", AmqpValue.Null
            },
            {
                "list", AmqpValue.FromList(1, "two", AmqpValue.FromList(3))
            },
            {
                "map", new AmqpMap
                {
                    {
                        "inner", new AmqpMap
                        {
                            {
                                "deep", 1
                            },
                        }
                    },
                }
            },
        };

        Read(Wire.Write(writer => FieldTableWriter.WriteTable(writer, table))).Equals(table).Should().BeTrue();
    }

    [Fact]
    public void ReadsTheOtherTagForLongAndADecimalWithTooManyPlaces()
    {
        ReadValue([(byte)'L', 0, 0, 0, 0, 0, 0, 0, 9]).AsInt64().Should().Be(9);
        ReadValue([(byte)'D', 30, 0, 0, 1, 0x2C]).AsDecimal().Should().Be(3e-28m);
        ReadValue([(byte)'D', 0, 0x80, 0, 0, 0]).AsDecimal().Should().Be(int.MinValue);
        ReadValue([(byte)'T', 0x7F, 255, 255, 255, 255, 255, 255, 255]).Kind.Should().Be(AmqpValueKind.Timestamp);
    }

    [Theory]
    [InlineData("00000003 0161 5A")]
    [InlineData("00000002 0261")]
    [InlineData("00000009 0161 74 01")]
    [InlineData("FFFFFFFF 0161 74 01")]
    [InlineData("00000004 0161 49 00")]
    [InlineData("0000000B 0161 53 7FFFFFFF 61626364")]
    [InlineData("0000000B 0161 41 00000010 74017401")]
    [InlineData("0000000B 0161 46 00000010 01617401")]
    [InlineData("000000")]
    public void RefusesMalformedTables(string hex)
    {
        var data = Convert.FromHexString(hex.Replace(" ", string.Empty, StringComparison.Ordinal));

        FluentActions.Invoking(() => Read(data)).Should().Throw<HareProtocolException>();
    }

    [Theory]
    [InlineData((byte)'F')]
    [InlineData((byte)'A')]
    public void RefusesDeepNesting(byte tag)
    {
        byte[] value = [(byte)'V'];
        for (var i = 0; i < 10_000; i++)
        {
            byte[] content = tag == 'F' ? [1, (byte)'k', .. value] : value;
            value = [tag, .. Wire.Write(writer => writer.WriteUInt32((uint)content.Length)), .. content];
        }

        FluentActions.Invoking(() => ReadValue(value)).Should().Throw<HareProtocolException>();
    }

    [Fact]
    public void RefusesValuesThatTheProtocolCannotExpress()
    {
        AmqpMap? nested = null;
        for (var i = 0; i < 40; i++)
        {
            nested = new AmqpMap
            {
                {
                    "k", nested
                },
            };
        }

        FluentActions.Invoking(() => WriteValue(ulong.MaxValue)).Should().Throw<ArgumentException>();
        FluentActions.Invoking(() => WriteValue(Guid.NewGuid())).Should().Throw<ArgumentException>();
        FluentActions.Invoking(() => WriteValue(nested)).Should().Throw<ArgumentException>();
        FluentActions.Invoking(() => WriteValue(12345678901234567890m)).Should().Throw<ArgumentException>();
        FluentActions.Invoking(() => WriteValue(
                new AmqpMap
                {
                    {
                        1, "number as key"
                    },
                }))
            .Should()
            .Throw<ArgumentException>();
    }

    [Fact]
    public void RandomBytesGiveATableOrAProtocolError()
    {
        var random = new Random(4711);
        for (var i = 0; i < 20_000; i++)
        {
            var data = new byte[random.Next(4, 80)];
            random.NextBytes(data);
            data.AsSpan(0, 3).Clear();
            try
            {
                _ = Read(data).Count;
            }
            catch (HareProtocolException exception)
            {
                exception.Message.Should().StartWith("The broker sent");
            }
        }
    }

    private static byte[] WriteValue(AmqpValue value) =>
        Wire.Write(writer => FieldTableWriter.WriteValue(writer, value, depth: 0));

    private static AmqpMap Read(byte[] data)
    {
        var reader = new WireReader(data);
        return FieldTableReader.ReadTable(ref reader);
    }

    private static AmqpValue ReadValue(byte[] value) =>
        Read([.. Wire.Write(writer => writer.WriteUInt32((uint)value.Length + 2)), 1, (byte)'v', .. value])["v"];
}
