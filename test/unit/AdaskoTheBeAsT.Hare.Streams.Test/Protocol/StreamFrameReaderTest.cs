using System;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.Streams.Test.Support;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Protocol;

public sealed class StreamFrameReaderTest
{
    [Fact]
    public void ReadsEveryType()
    {
        var reader = new StreamFrameReader(
            Hex.Parse(
                "01 0203 04050607 08090a0b0c0d0e0f ffffffffffffffff 0002 c582 ffff 00000001 0001 61 ffffffff 00000001 0001 6b 0001 76"));

        reader.ReadByte().Should().Be(1);
        reader.ReadUInt16().Should().Be(0x0203);
        reader.ReadUInt32().Should().Be(0x04050607);
        reader.ReadUInt64().Should().Be(0x08090a0b0c0d0e0f);
        reader.ReadInt64().Should().Be(-1);
        reader.ReadString().Should().Be("\u0142");
        reader.ReadString().Should().BeNull();
        reader.ReadStringArray().Should().ContainSingle().Which.Should().Be("a");
        reader.ReadStringArray().Should().BeEmpty();
        reader.ReadStringMap().Should().Contain("k", "v");
        reader.Remaining.Should().Be(0);
    }

    [Theory]
    [InlineData("")]
    [InlineData("00")]
    [InlineData("0003 6162")]
    [InlineData("8000 6162")]
    [InlineData("fffe")]
    public void AStringThatEndsEarlyIsRefused(string bytes) =>
        Reading(bytes, static data => new StreamFrameReader(data).ReadString())
            .Should()
            .Throw<HareProtocolException>();

    [Theory]
    [InlineData("7fffffff 0001 61")]
    [InlineData("00000002 0001 61")]
    [InlineData("80000000")]
    [InlineData("000000")]
    public void AnArrayLongerThanItsFrameIsRefusedBeforeItIsAllocated(string bytes)
    {
        Reading(bytes, static data => new StreamFrameReader(data).ReadStringArray())
            .Should()
            .Throw<HareProtocolException>();
        Reading(bytes, static data => new StreamFrameReader(data).ReadStringMap())
            .Should()
            .Throw<HareProtocolException>();
    }

    [Fact]
    public void ANegativeLengthCannotBeTaken() =>
        Reading("0102", static data => new StreamFrameReader(data).Take(-1).ToArray())
            .Should()
            .Throw<HareProtocolException>();

    private static Action Reading(
        string bytes,
        Func<byte[], object?> read) =>
        () => read(Hex.Parse(bytes));
}
