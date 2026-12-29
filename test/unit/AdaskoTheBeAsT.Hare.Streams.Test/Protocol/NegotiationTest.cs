using System;
using System.Linq;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Protocol;

public sealed class NegotiationTest
{
    [Theory]
    [InlineData(1000, 60, 5000, 30, 1000, 30)]
    [InlineData(5000, 30, 1000, 60, 1000, 30)]
    [InlineData(0, 0, 5000, 20, 5000, 20)]
    [InlineData(5000, 60, 5000, 0, 5000, 0)]
    [InlineData(5000, 60, 5000, 0.2, 5000, 1)]
    public void TheSmallerValueWinsAndZeroMeansNoLimit(
        uint brokerFrame,
        uint brokerHeartbeat,
        int clientFrame,
        double clientHeartbeat,
        uint expectedFrame,
        uint expectedHeartbeat)
    {
        var settings = new TuneSettings(brokerFrame, brokerHeartbeat)
            .Negotiate(clientFrame, TimeSpan.FromSeconds(clientHeartbeat));

        settings.Should().Be(new TuneSettings(expectedFrame, expectedHeartbeat));
    }

    [Theory]
    [InlineData("3.10.25", false, false)]
    [InlineData("3.11.0", true, false)]
    [InlineData("3.12.14", true, false)]
    [InlineData("3.13.0-rc.1", true, true)]
    [InlineData("4.4.2", true, true)]
    [InlineData("4.1.0+12.gabc", true, true)]
    [InlineData("", true, true)]
    [InlineData("development", true, true)]
    public void TheBrokerVersionDecidesAboutOptionalCommands(
        string version,
        bool canExchange,
        bool canRefresh)
    {
        BrokerCapabilities.CanExchangeCommands(version).Should().Be(canExchange);
        new BrokerCapabilities(version, []).SupportsSecretRefresh.Should().Be(canRefresh);
    }

    [Theory]
    [InlineData(1, 1, false)]
    [InlineData(1, 2, true)]
    [InlineData(2, 5, true)]
    [InlineData(3, 5, false)]
    public void FiltersNeedTheSecondVersionOfPublish(
        ushort minimum,
        ushort maximum,
        bool expected)
    {
        var capabilities = new BrokerCapabilities(
            "4.4.2",
            [new CommandVersionRange(StreamCommandKey.Publish, minimum, maximum)]);

        capabilities.SupportsFiltering.Should().Be(expected);
        capabilities.SupportsOffsetResolution.Should().BeFalse();
    }

    [Fact]
    public void ACommandThatIsListedTwiceIsAccepted()
    {
        var range = new CommandVersionRange(StreamCommandKey.ResolveOffsetSpec, 1, 1);

        new BrokerCapabilities("4.4.2", [range, range]).SupportsOffsetResolution.Should().BeTrue();
    }

    [Fact]
    public void TheClientAnnouncesEveryCommandOnce() =>
        BrokerCapabilities.Client.Select(range => (int)range.Key).Should().Equal(Enumerable.Range(1, 0x1f));

    [Theory]
    [InlineData(StreamResponseCode.StreamNotAvailable, true)]
    [InlineData(StreamResponseCode.InternalError, true)]
    [InlineData(StreamResponseCode.StreamDoesNotExist, false)]
    [InlineData(StreamResponseCode.AccessRefused, false)]
    [InlineData(StreamResponseCode.PreconditionFailed, false)]
    public void OnlySomeErrorsAreWorthARetry(
        StreamResponseCode code,
        bool isTransient)
    {
        var error = StreamErrors.Create(code, "Opening").Should().BeOfType<Core.BrokerException>().Subject;

        error.IsTransient.Should().Be(isTransient);
        error.Code.Should().Be((int)code);
        error.Condition.Should().Be(code.ToString());
    }

    [Theory]
    [InlineData(StreamResponseCode.SaslMechanismNotSupported)]
    [InlineData(StreamResponseCode.AuthenticationFailure)]
    [InlineData(StreamResponseCode.SaslError)]
    [InlineData(StreamResponseCode.AuthenticationFailureLoopback)]
    public void RefusedCredentialsHaveTheirOwnException(StreamResponseCode code) =>
        StreamErrors.Create(code, "Opening").Should().BeOfType<Core.AuthenticationFailedException>();
}
