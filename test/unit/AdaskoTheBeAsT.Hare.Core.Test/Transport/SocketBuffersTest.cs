using System;
using System.Net.Sockets;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Transport;

public sealed class SocketBuffersTest
{
    [Theory]
    [InlineData(null, true, 1024 * 1024)]
    [InlineData(null, false, null)]
    [InlineData(32768, true, 32768)]
    [InlineData(32768, false, 32768)]
    public void OnlyWindowsGetsLargerBuffersByDefault(
        int? configured,
        bool isWindows,
        int? expected) =>
        SocketBuffers.GetSize(configured, isWindows).Should().Be(expected);

    [Fact]
    public void ConfiguredSizesReachTheSocket()
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);

        SocketBuffers.Apply(
            socket,
            new SocketTransportOptions
            {
                SendBufferSize = 40000,
                ReceiveBufferSize = 50000,
            });

        // Linux reserves more than it was asked for.
        socket.SendBufferSize.Should().BeGreaterThanOrEqualTo(40000);
        socket.ReceiveBufferSize.Should().BeGreaterThanOrEqualTo(50000);
    }

    [Fact]
    public void OtherSystemsKeepTheirChoiceWithoutSettings()
    {
        using var untouched = new Socket(SocketType.Stream, ProtocolType.Tcp);
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);

        SocketBuffers.Apply(socket, new SocketTransportOptions());

        var isWindows = OperatingSystem.IsWindows();
        socket.ReceiveBufferSize.Should()
            .Be(isWindows ? SocketBuffers.WindowsBufferSize : untouched.ReceiveBufferSize);
        socket.SendBufferSize.Should().Be(isWindows ? SocketBuffers.WindowsBufferSize : untouched.SendBufferSize);
    }

    [Theory]
    [InlineData(0, null)]
    [InlineData(-1, null)]
    [InlineData(null, 0)]
    public void SizesMustBePositive(
        int? sendBufferSize,
        int? receiveBufferSize)
    {
        var options = new SocketTransportOptions
        {
            SendBufferSize = sendBufferSize,
            ReceiveBufferSize = receiveBufferSize,
        };

        FluentActions.Invoking(() => new SocketTransportFactory(options))
            .Should()
            .Throw<ArgumentOutOfRangeException>();
    }
}
