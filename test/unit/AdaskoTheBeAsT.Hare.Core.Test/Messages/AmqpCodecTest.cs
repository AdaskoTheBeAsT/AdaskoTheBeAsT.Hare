using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Messages;

public sealed class AmqpCodecTest
{
    private static readonly Guid SampleGuid = new("00112233-4455-6677-8899-aabbccddeeff");

    public static TheoryData<string, string> SpecificationExamples() =>
        new()
        {
            {
                "null", "40"
            },
            {
                "true", "41"
            },
            {
                "false", "42"
            },
            {
                "ubyte 7", "5007"
            },
            {
                "byte -1", "51ff"
            },
            {
                "ushort 258", "600102"
            },
            {
                "short -2", "61fffe"
            },
            {
                "uint 0", "43"
            },
            {
                "uint 200", "52c8"
            },
            {
                "uint 256", "7000000100"
            },
            {
                "int -5", "54fb"
            },
            {
                "int 128", "7100000080"
            },
            {
                "ulong 0", "44"
            },
            {
                "ulong 255", "53ff"
            },
            {
                "ulong max", "80ffffffffffffffff"
            },
            {
                "long -128", "5580"
            },
            {
                "long -129", "81ffffffffffffff7f"
            },
            {
                "float 1", "723f800000"
            },
            {
                "double -2", "82c000000000000000"
            },
            {
                "char €", "73000020ac"
            },
            {
                "timestamp 1", "830000000000000001"
            },
            {
                "uuid", "9800112233445566778899aabbccddeeff"
            },
            {
                "binary", "a003010203"
            },
            {
                "string", "a103e282ac"
            },
            {
                "symbol", "a3026f6b"
            },
            {
                "empty list", "45"
            },
            {
                "list", "d0000000080000000241a10161"
            },
        };

    [Theory]
    [MemberData(nameof(SpecificationExamples))]
    public void EncodingMatchesTheSpecification(
        string name,
        string expectedHex)
    {
        var value = Examples()[name];

        var encoded = Codec.Encode(value);

        Convert.ToHexStringLower(encoded).Should().Be(expectedHex);
        Codec.Decode(encoded).Should().Be(value);
    }

    [Theory]
    [InlineData("70000000ff", 255L)]
    [InlineData("80000000000000000a", 10L)]
    [InlineData("8100000000000000fe", 254L)]
    [InlineData("71ffffffff", -1L)]
    public void LongIntegerFormsAreAccepted(
        string hex,
        long expected) =>
        Codec.Decode(Convert.FromHexString(hex)).AsInt64().Should().Be(expected);

    [Theory]
    [InlineData("5601", true)]
    [InlineData("5600", false)]
    public void ByteFormOfBooleanIsAccepted(
        string hex,
        bool expected) =>
        Codec.Decode(Convert.FromHexString(hex)).AsBoolean().Should().Be(expected);

    [Fact]
    public void ShortFormsOfCompoundTypesAreAccepted()
    {
        Codec.Decode(Convert.FromHexString("c0050241a10161")).AsList().Should().Equal(true, "a");
        Codec.Decode(Convert.FromHexString("c10602a101615201")).AsMap()["a"].AsInt64().Should().Be(1);
        Codec.Decode(Convert.FromHexString("e00602600001" + "0002"))
            .AsList()
            .Select(v => v.AsInt64())
            .Should()
            .Equal(1, 2);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(85)]
    [InlineData(86)]
    [InlineData(255)]
    [InlineData(256)]
    [InlineData(70_000)]
    public void TextAndBinaryOfAnyLengthRoundTrip(int length)
    {
        var text = string.Concat(Enumerable.Repeat("ż€", length / 2)) + new string('x', length % 2);
        var binary = Encoding.UTF8.GetBytes(text);
        var symbol = new string('s', length);

        Codec.Decode(Codec.Encode((AmqpValue)text)).AsString().Should().Be(text);
        Codec.Decode(Codec.Encode((AmqpValue)binary)).AsBinary().ToArray().Should().Equal(binary);
        Codec.Decode(Codec.Encode(AmqpValue.FromSymbol(symbol))).Should().Be(AmqpValue.FromSymbol(symbol));
    }

    [Fact]
    public void ArraysOfEverySupportedKindRoundTrip()
    {
        AmqpValue[][] arrays =
        [
            [true, false],
            [(byte)1, (byte)255],
            [(ushort)1, ushort.MaxValue],
            [1U, uint.MaxValue],
            [-1, int.MaxValue],
            [1UL, ulong.MaxValue],
            [-1L, long.MinValue],
            [AmqpValue.FromUnixMilliseconds(1), AmqpValue.FromUnixMilliseconds(-1)],
            [SampleGuid, Guid.Empty],
            [
                new byte[]
                {
                    1,
                },
                new byte[300],
            ],
            ["a", new string('€', 200)],
            [AmqpValue.FromSymbol("a"), AmqpValue.FromSymbol("b")],
            [],
        ];

        foreach (var array in arrays)
        {
            var value = AmqpValue.FromArray(array);
            Codec.Decode(Codec.Encode(value)).Should().Be(value);
        }
    }

    [Fact]
    public void NestedValuesRoundTrip()
    {
        var map = new AmqpMap
        {
            ["list"] = AmqpValue.FromList(1, "two", AmqpValue.Null, AmqpValue.FromList()),
            ["map"] = new AmqpMap
            {
                ["inner"] = 1.5,
            },
            ["described"] = AmqpValue.FromDescribed(new AmqpDescribed(AmqpValue.FromSymbol("x:y"), 7L)),
        };
        map.Add(5, "a key that is no text");

        var decoded = Codec.Decode(Codec.Encode(AmqpValue.FromMap(map)));

        decoded.Should().Be(AmqpValue.FromMap(map));
        decoded.AsMap().TryGetValue((AmqpValue)5, out var value).Should().BeTrue();
        value.AsString().Should().Be("a key that is no text");
    }

    [Fact]
    public void SkipMovesOverEveryKindOfValue()
    {
        var values = Examples()
            .Values
            .Append(
                AmqpValue.FromMap(
                    new AmqpMap
                    {
                        ["a"] = 1,
                    }))
            .Append(AmqpValue.FromArray(1, 2));
        foreach (var value in values)
        {
            var reader = new AmqpReader([.. Codec.Encode(value), 0x41]);
            reader.Skip();
            reader.ReadBoolean().Should().BeTrue();
            reader.IsAtEnd.Should().BeTrue();
        }
    }

    [Fact]
    public void ValuesThatAmqpCannotCarryAreRefused()
    {
        FluentActions.Invoking(() => Codec.Encode((AmqpValue)1.5m)).Should().Throw<ArgumentException>();
        FluentActions.Invoking(() => AmqpValue.FromArray(1, "a")).Should().Throw<ArgumentException>();
        FluentActions.Invoking(() => AmqpValue.FromSymbol("ż")).Should().Throw<ArgumentException>();
    }

    private static Dictionary<string, AmqpValue> Examples() =>
        new(StringComparer.Ordinal)
        {
            ["null"] = AmqpValue.Null,
            ["true"] = true,
            ["false"] = false,
            ["ubyte 7"] = (byte)7,
            ["byte -1"] = (sbyte)-1,
            ["ushort 258"] = (ushort)258,
            ["short -2"] = (short)-2,
            ["uint 0"] = 0U,
            ["uint 200"] = 200U,
            ["uint 256"] = 256U,
            ["int -5"] = -5,
            ["int 128"] = 128,
            ["ulong 0"] = 0UL,
            ["ulong 255"] = 255UL,
            ["ulong max"] = ulong.MaxValue,
            ["long -128"] = -128L,
            ["long -129"] = -129L,
            ["float 1"] = 1f,
            ["double -2"] = -2d,
            ["char €"] = '€',
            ["timestamp 1"] = DateTimeOffset.UnixEpoch.AddMilliseconds(1),
            ["uuid"] = SampleGuid,
            ["binary"] = new byte[]
            {
                1,
                2,
                3,
            },
            ["string"] = "€",
            ["symbol"] = AmqpValue.FromSymbol("ok"),
            ["empty list"] = AmqpValue.FromList(),
            ["list"] = AmqpValue.FromList(true, "a"),
        };
}
