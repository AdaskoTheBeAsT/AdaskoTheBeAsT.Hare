using System;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Transport;

public sealed class ConnectionUriTest
{
    [Theory]
    [InlineData("amqp://host", "host", 5672, false, "/")]
    [InlineData("amqp://host/", "host", 5672, false, "/")]
    [InlineData("amqps://host/%2F", "host", 5671, true, "/")]
    [InlineData("rabbitmq-stream://host:1234/a%2Fb", "host", 1234, false, "a/b")]
    [InlineData("rabbitmq-stream+tls://[::1]/vh", "::1", 5551, true, "vh")]
    public void ParsesAddress(
        string value,
        string host,
        int port,
        bool useTls,
        string virtualHost)
    {
        var uri = ConnectionUri.Parse(value);

        uri.Endpoint.Should().Be(new HareEndpoint(host, port));
        uri.UseTls.Should().Be(useTls);
        uri.VirtualHost.Should().Be(virtualHost);
        uri.UserName.Should().BeNull();
    }

    [Fact]
    public void ParsesCredentialsAndHidesThem()
    {
        var uri = ConnectionUri.Parse("amqp://us%40er:p%3Aw@host");

        uri.UserName.Should().Be("us@er");
        uri.Password.Should().Be("p:w");
        uri.ToString().Should().NotContain("p:w").And.NotContain("us@er");
    }

    [Theory]
    [InlineData("http://host")]
    [InlineData("amqp://host/a/b")]
    [InlineData("host:5672")]
    public void RejectsOtherText(string value) =>
        FluentActions.Invoking(() => ConnectionUri.Parse(value)).Should().Throw<FormatException>();
}
