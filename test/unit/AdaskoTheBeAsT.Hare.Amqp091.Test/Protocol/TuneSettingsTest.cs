using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Protocol;

public sealed class TuneSettingsTest
{
    [Theory]
    [InlineData(0, 0, 0, 100, 8192, 60)]
    [InlineData(50, 4096, 10, 50, 4096, 10)]
    [InlineData(500, 131072, 580, 100, 8192, 60)]
    public void TakesTheSmallerLimitAndReadsZeroAsNoLimit(
        int channels,
        int frameSize,
        int heartbeat,
        int expectedChannels,
        int expectedFrameSize,
        int expectedHeartbeat) =>
        new TuneSettings((ushort)channels, frameSize, (ushort)heartbeat)
            .Negotiate(new TuneSettings(100, 8192, 60))
            .Should()
            .Be(new TuneSettings((ushort)expectedChannels, expectedFrameSize, (ushort)expectedHeartbeat));

    [Fact]
    public void ClientCanSwitchHeartbeatsOff() =>
        new TuneSettings(0, 0, 60).Negotiate(new TuneSettings(1, 4096, 0)).HeartbeatSeconds.Should().Be(0);
}
