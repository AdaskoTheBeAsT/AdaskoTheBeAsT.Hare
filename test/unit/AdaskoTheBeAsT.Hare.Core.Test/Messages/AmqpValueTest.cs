using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Messages;

public sealed class AmqpValueTest
{
    [Fact]
    public void IntegersConvertWhenTheyFit()
    {
        ((AmqpValue)(byte)5).AsInt64().Should().Be(5);
        ((AmqpValue)5).AsUInt64().Should().Be(5);
        ((AmqpValue)ulong.MaxValue).TryGetInt64(out _).Should().BeFalse();
        FluentActions.Invoking(() => ((AmqpValue)(-1)).AsUInt64()).Should().Throw<InvalidOperationException>();
        FluentActions.Invoking(() => ((AmqpValue)"5").AsInt64())
            .Should()
            .Throw<InvalidOperationException>()
            .WithMessage("*String*");
    }

    [Fact]
    public void NullReferencesBecomeNull()
    {
        ((AmqpValue)(string?)null).IsNull.Should().BeTrue();
        ((AmqpValue)(byte[]?)null).IsNull.Should().BeTrue();
        ((AmqpValue)(AmqpMap?)null).IsNull.Should().BeTrue();
        AmqpValue.FromSymbol(value: null).IsNull.Should().BeTrue();
        default(AmqpValue).Should().Be(AmqpValue.Null);
    }

    [Fact]
    public void EqualityComparesKindAndContent()
    {
        ((AmqpValue)1).Should().NotBe((AmqpValue)1L);
        ((AmqpValue)"a").Should().NotBe(AmqpValue.FromSymbol("a"));
        ((AmqpValue)new byte[]
            {
                1,
            }).Should()
            .Be(
                (AmqpValue)new byte[]
                {
                    1,
                });
        AmqpValue.FromList(1, "a").Should().Be(AmqpValue.FromList(1, "a"));
        AmqpValue.FromList(1, "a").GetHashCode().Should().Be(AmqpValue.FromList(1, "a").GetHashCode());
        ((AmqpValue)new byte[]
            {
                1,
            }).GetHashCode()
            .Should()
            .Be(
                ((AmqpValue)new byte[]
                {
                    1,
                }).GetHashCode());
    }

    [Fact]
    public void TextFormUsesTheInvariantCulture()
    {
        var previous = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("pl-PL");
            ((AmqpValue)1.5).ToString().Should().Be("1.5");
            ((AmqpValue)1.5m).ToString().Should().Be("1.5");
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }

        new AmqpMap
            {
                ["a"] = AmqpValue.FromList(1, true),
            }.ToString()
            .Should()
            .Be("{a: [1, true]}");
        ((AmqpValue)new byte[3]).ToString().Should().Be("binary(3)");
    }

    [Fact]
    public void MapKeepsTheOrderAndReplacesByKey()
    {
        var map = new AmqpMap
        {
            ["b"] = 1,
            ["a"] = 2,
        };
        map["b"] = 3;

        map.Select(entry => entry.Key.AsString()).Should().Equal("b", "a");
        map["b"].AsInt64().Should().Be(3);
        map.Remove("b").Should().BeTrue();
        map.Remove("b").Should().BeFalse();
        map.ContainsKey("b").Should().BeFalse();
        FluentActions.Invoking(() => map["b"]).Should().Throw<KeyNotFoundException>();
    }

    [Fact]
    public void MapEqualityIgnoresTheOrder()
    {
        var first = new AmqpMap
        {
            ["a"] = 1,
            ["b"] = 2,
        };
        var second = new AmqpMap
        {
            ["b"] = 2,
            ["a"] = 1,
        };

        first.Equals(second).Should().BeTrue();
        first.GetHashCode().Should().Be(second.GetHashCode());
        second["a"] = 5;
        first.Equals(second).Should().BeFalse();
    }
}
