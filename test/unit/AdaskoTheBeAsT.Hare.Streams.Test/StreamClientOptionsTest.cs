using System;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test;

public sealed class StreamClientOptionsTest
{
    [Theory]
    [InlineData(0, null)]
    [InlineData(null, -1)]
    public void SocketBuffersMustBePositive(
        int? sendBufferSize,
        int? receiveBufferSize)
    {
        var validate = new StreamClientOptions
        {
            SendBufferSize = sendBufferSize,
            ReceiveBufferSize = receiveBufferSize,
        }.Validate;

        validate.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void TheSettingsReachTheSocket()
    {
        var tls = new TlsOptions();

        var options = new StreamClientOptions
        {
            Tls = tls,
            SendBufferSize = 1,
            ReceiveBufferSize = 2,
        }.CreateSocketOptions();

        options.Tls.Should().BeSameAs(tls);
        options.SendBufferSize.Should().Be(1);
        options.ReceiveBufferSize.Should().Be(2);
    }
}
