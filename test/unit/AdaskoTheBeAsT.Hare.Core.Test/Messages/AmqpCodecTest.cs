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
    private static readonly Guid SampleGuid = new(
        0x00112233,
        0x4455,
        0x6677,
        0x88,
        0x99,
        0xaa,
        0xbb,
        0xcc,
        0xdd,
        0xee,
        0xff);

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
        Codec.Decode(Convert.FromHexString("e006026000010002"))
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
            [AmqpValue.Null, AmqpValue.Null],
            [true, false],
            [(byte)1, (byte)255],
            [(sbyte)-128, (sbyte)127],
            [(ushort)1, ushort.MaxValue],
            [(short)-32768, (short)32767],
            [1U, uint.MaxValue],
            [-1, int.MaxValue],
            [1UL, ulong.MaxValue],
            [-1L, long.MinValue],
            [1.5f, -2.25f],
            [1.5d, -2.25d],
            [1.5m, -12345678901234567890123456.78m, decimal.MaxValue],
            ['a', '€'],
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
            [AmqpValue.FromList(), AmqpValue.FromList()],
            [
                AmqpValue.FromList(1, "two"), AmqpValue.FromList(),
                AmqpValue.FromList(true, AmqpValue.FromList("nested")),
            ],
            [
                new AmqpMap
                {
                    ["a"] = 1,
                },
                new AmqpMap
                {
                    ["b"] = "two",
                },
            ],
            [AmqpValue.FromArray(1, 2), AmqpValue.FromArray("x", "y")],
            [],
        ];

        foreach (var array in arrays)
        {
            var value = AmqpValue.FromArray(array);
            Codec.Decode(Codec.Encode(value)).Should().Be(value);
        }
    }

    [Fact]
    public void DecimalsUseShortestIeee754BidEncodingAndRoundTrip()
    {
        // decimal32 (0x74): 1.5 -> sign=0, exp=-1 (biased 100 = 0x64), sig=15 -> 0x3200000f
        var d32Small = Codec.Encode((AmqpValue)1.5m);
        Convert.ToHexStringLower(d32Small).Should().Be("743200000f");
        Codec.Decode(d32Small).AsDecimal().Should().Be(1.5m);

        // decimal32 large combination prefix (0x74): 9999999 -> sign=0, exp=0 (biased 101 = 0x65), sig=9999999 -> 0x6cb8967f
        var d32Large = Codec.Encode((AmqpValue)9_999_999m);
        Convert.ToHexStringLower(d32Large).Should().Be("746cb8967f");
        Codec.Decode(d32Large).AsDecimal().Should().Be(9_999_999m);

        // decimal64 (0x84): 10_000_000 exceeds 7 digits, fits in 16 digits
        var d64Small = Codec.Encode((AmqpValue)10_000_000m);
        d64Small[0].Should().Be(0x84);
        d64Small.Should().HaveCount(9);
        Codec.Decode(d64Small).AsDecimal().Should().Be(10_000_000m);

        // decimal64 large combination prefix (0x84): 9_999_999_999_999_999 exceeds 2^53 - 1
        var d64Large = Codec.Encode((AmqpValue)9_999_999_999_999_999m);
        d64Large[0].Should().Be(0x84);
        d64Large.Should().HaveCount(9);
        Codec.Decode(d64Large).AsDecimal().Should().Be(9_999_999_999_999_999m);

        // decimal128 (0x94): exceeds 16 digits
        decimal[] values =
        [
            0m,
            0.00m,
            -0.00m,
            1.50m,
            -1.5m,
            -9_999_999m,
            -9_999_999_999_999_999m,
            10_000_000_000_000_000m,
            12345678901234567890123456.78m,
            0.0000000000000000000000000001m,
            decimal.MaxValue,
            decimal.MinValue,
        ];

        foreach (var value in values)
        {
            var encoded = Codec.Encode((AmqpValue)value);
            var decoded = Codec.Decode(encoded).AsDecimal();
            decoded.Should().Be(value);
            decimal.GetBits(decoded).Should().Equal(decimal.GetBits(value));

            var reader = new AmqpReader(encoded);
            reader.ReadDecimal().Should().Be(value);
            reader.IsAtEnd.Should().BeTrue();
        }
    }

    [Theory]
    [InlineData("743400000c", "12000")] // decimal32: 12 * 10^3 (biased exp = 104 = 0x68, 0x68 << 23 = 0x34000000)
    [InlineData("746cbfffff", "0")] // decimal32 non-canonical significand (> 9999999) decodes as 0
    [InlineData(
        "8431e000000000002a",
        "420")] // decimal64: 42 * 10^1 (biased exp = 399 = 0x18f, 0x18f << 53 = 0x31e0...)
    [InlineData(
        "9430440000000000000000000000000007",
        "700")] // decimal128: 7 * 10^2 (biased exp = 6178 = 0x1822, << 49 = 0x3044...)
    [InlineData("9460000000000000000000000000000000", "0")] // decimal128 non-canonical large prefix decodes as 0
    public void WireDecimalFormsAreDecoded(
        string hex,
        string expectedText)
    {
        var expected = decimal.Parse(expectedText, System.Globalization.CultureInfo.InvariantCulture);
        Codec.Decode(Convert.FromHexString(hex)).AsDecimal().Should().Be(expected);
    }

    [Theory]
    [InlineData("7478000000")] // Positive infinity (decimal32)
    [InlineData("74f8000000")] // Negative infinity (decimal32)
    [InlineData("747c000000")] // Quiet NaN (decimal32)
    [InlineData("847800000000000000")] // Positive infinity (decimal64)
    [InlineData("847c00000000000000")] // Quiet NaN (decimal64)
    [InlineData("9478000000000000000000000000000000")] // Positive infinity (decimal128)
    [InlineData("947c000000000000000000000000000000")] // decimal128 qNaN
    [InlineData("745f800001")] // decimal32: 1 * 10^90 overflows System.Decimal
    public void UnrepresentableDecimalsAreRejected(string hex) =>
        FluentActions.Invoking(() => Codec.Decode(Convert.FromHexString(hex)))
            .Should()
            .Throw<HareProtocolException>();

    [Fact]
    public void ShortArraysOfListsAreAccepted()
    {
        // array8 (0xe0), size=11, count=2, element-constructor=list8 (0xc0):
        //   list 1: size=3, count=2, true (0x41), uint0 (0x43)
        //   list 2: size=4, count=1, str8 "a" (0xa1 0x01 0x61)
        var shortLists = Convert.FromHexString("e00b02c0030241430401a10161");
        var decoded = Codec.Decode(shortLists);
        decoded.Kind.Should().Be(AmqpValueKind.Array);
        decoded.AsList()
            .Should()
            .Equal(
                AmqpValue.FromList(true, 0U),
                AmqpValue.FromList("a"));

        // array8 (0xe0), size=2, count=3, element-constructor=list0 (0x45)
        var emptyLists = Convert.FromHexString("e0020345");
        var decodedEmpty = Codec.Decode(emptyLists);
        decodedEmpty.AsList()
            .Should()
            .Equal(
                AmqpValue.FromList(),
                AmqpValue.FromList(),
                AmqpValue.FromList());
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
        var described = AmqpValue.FromDescribed(new AmqpDescribed(AmqpValue.FromSymbol("x:y"), 1));
        FluentActions.Invoking(() => Codec.Encode(AmqpValue.FromArray(described))).Should().Throw<ArgumentException>();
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
