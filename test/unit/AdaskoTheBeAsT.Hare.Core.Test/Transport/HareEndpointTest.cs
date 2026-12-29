using System;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Transport;

public sealed class HareEndpointTest
{
    [Fact]
    public void TextFormCanBeUsedInAUri()
    {
        new HareEndpoint("broker", 5672).ToString().Should().Be("broker:5672");
        new HareEndpoint("::1", 5672).ToString().Should().Be("[::1]:5672");
    }

    [Theory]
    [InlineData("", 1)]
    [InlineData(" ", 1)]
    [InlineData("a", 0)]
    [InlineData("a", 65536)]
    public void InvalidAddressesAreRefused(
        string host,
        int port) =>
        FluentActions.Invoking(() => new HareEndpoint(host, port)).Should().Throw<ArgumentException>();

    [Fact]
    public void EqualAddressesAreEqual() => new HareEndpoint("a", 1).Should().Be(new HareEndpoint("a", 1));
}
