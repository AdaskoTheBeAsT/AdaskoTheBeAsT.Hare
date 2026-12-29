using System;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Protocol;

/// <summary>Reads performatives from bytes that were written by hand from the specification.</summary>
public sealed class InboundFrameTest
{
    [Fact]
    public void HeaderWithAnExtendedPartIsSkipped()
    {
        var frame = InboundFrame.Parse(FrameBytes.Parse("00000010 03000105 aabbccdd 00531745"));

        frame.Channel.Should().Be(0x0105);
        frame.BodyStart.Should().Be(12);
        Convert.ToHexStringLower(frame.Body).Should().Be("00531745");
    }

    [Theory]
    [InlineData("00000008 01000000")]
    [InlineData("00000008 03000000")]
    [InlineData("00000008 02020000")]
    public void BrokenHeaderIsRefused(string hex)
    {
        var parse = () => InboundFrame.Parse(FrameBytes.Parse(hex)).Channel;

        parse.Should().Throw<HareProtocolException>();
    }

    [Theory]
    [InlineData("005340 c0 0b 01 e0 08 01 a3 05 504c41494e", "PLAIN")]
    [InlineData("005340 c0 08 01 a3 05 504c41494e", "PLAIN")]
    [InlineData("005340 c0 09 01 e0 06 02 a3 01 41 01 42", "A,B")]
    public void SaslMechanisms(
        string hex,
        string expected)
    {
        var fields = FrameBytes.OpenFields(FrameBytes.Parse(hex));

        string.Join(',', SaslMechanismsPerformative.Read(ref fields).Names).Should().Be(expected);
    }

    [Theory]
    [InlineData("005340 45")]
    [InlineData("005340 c0 05 01 e0 02 00 40")]
    public void SaslMechanismsWithoutNames(string hex)
    {
        var read = () =>
        {
            var fields = FrameBytes.OpenFields(FrameBytes.Parse(hex));
            return SaslMechanismsPerformative.Read(ref fields).Names.Count;
        };

        if (hex.EndsWith("45", StringComparison.Ordinal))
        {
            read.Should().Throw<HareProtocolException>();
        }
        else
        {
            read().Should().Be(0);
        }
    }

    [Fact]
    public void OpenWithDefaults()
    {
        var fields = FrameBytes.OpenFields(FrameBytes.Parse("005310 c0 04 01 a1 01 62"));

        OpenPerformative.Read(ref fields)
            .Should()
            .Be(
                new OpenPerformative(uint.MaxValue, ushort.MaxValue, IdleTimeoutMilliseconds: null, Properties: null));
    }

    [Fact]
    public void OpenWithAllFields()
    {
        var fields = FrameBytes.OpenFields(
            FrameBytes.Parse(
                "005310 c0 1f 0a a10162 40 7000000200 6000ff 700000ea60 40 40 40 40 c1 07 02 a30161 a10162"));

        var open = OpenPerformative.Read(ref fields);

        open.MaxFrameSize.Should().Be(512);
        open.ChannelMax.Should().Be(255);
        open.IdleTimeoutMilliseconds.Should().Be(60_000);
        open.Properties!["a"].AsString().Should().Be("b");
    }

    [Fact]
    public void Begin()
    {
        var fields = FrameBytes.OpenFields(FrameBytes.Parse("005311 c0 0f 04 600003 43 7000000190 70ffffffff"));

        BeginPerformative.Read(ref fields).Should().Be(new BeginPerformative(3, 0, 400, uint.MaxValue));
    }

    [Fact]
    public void AttachOfTheBroker()
    {
        var fields = FrameBytes.OpenFields(
            FrameBytes.Parse(
                "005312 c0 33 0b a1016e 5202 42 5000 5000 "
                + "005328 c0 16 08 a1022f71 404040404040 c1 09 02 a30166 00a3016641 "
                + "005329 c0 02 01 40 40 40 5205 5364"));

        var attach = AttachPerformative.Read(ref fields);

        attach.Name.Should().Be("n");
        attach.Handle.Should().Be(2);
        attach.IsReceiver.Should().BeFalse();
        attach.HasSource.Should().BeTrue();
        attach.HasTarget.Should().BeTrue();
        attach.Filter!.ContainsKey("f").Should().BeTrue();
        attach.InitialDeliveryCount.Should().Be(5);
        attach.MaxMessageSize.Should().Be(100);
    }

    [Fact]
    public void AttachThatRefusesHasNoTarget()
    {
        var fields = FrameBytes.OpenFields(FrameBytes.Parse("005312 c0 0d 07 a1016e 43 41 40 40 005328 45 40"));

        var attach = AttachPerformative.Read(ref fields);

        attach.HasSource.Should().BeTrue();
        attach.HasTarget.Should().BeFalse();
    }

    [Fact]
    public void Flow()
    {
        var fields = FrameBytes.OpenFields(
            FrameBytes.Parse(
                "005313 c0 27 0b 5201 520a 5202 520b 43 5203 5264 40 41 5601 "
                + "c1 13 02 a30f 7261626269746d713a616374697665 41"));

        var flow = FlowPerformative.Read(ref fields);

        flow.NextIncomingId.Should().Be(1);
        flow.IncomingWindow.Should().Be(10);
        flow.Handle.Should().Be(0);
        flow.DeliveryCount.Should().Be(3);
        flow.LinkCredit.Should().Be(100);
        flow.Drain.Should().BeTrue();
        flow.Echo.Should().BeTrue();
        flow.Properties!["rabbitmq:active"].AsBoolean().Should().BeTrue();
    }

    [Fact]
    public void Transfer()
    {
        var fields = FrameBytes.OpenFields(
            FrameBytes.Parse(
                "005314 c0 0e 0a 43 5207 a00101 43 42 41 40 40 40 41"));

        TransferPerformative.Read(ref fields)
            .Should()
            .Be(
                new TransferPerformative(0, 7, IsSettled: false, HasMore: true, IsAborted: true));
    }

    [Fact]
    public void DispositionOfOneMessage()
    {
        var fields = FrameBytes.OpenFields(FrameBytes.Parse("005315 c0 0a 05 41 5207 40 41 00532445"));

        DispositionPerformative.Read(ref fields)
            .Should()
            .Be(
                new DispositionPerformative(
                    IsFromReceiver: true,
                    7,
                    7,
                    IsSettled: true,
                    AmqpOutcome.Accepted,
                    Error: null));
    }

    [Theory]
    [InlineData("24", AmqpOutcome.Accepted)]
    [InlineData("25", AmqpOutcome.Rejected)]
    [InlineData("26", AmqpOutcome.Released)]
    [InlineData("27", AmqpOutcome.Modified)]
    [InlineData("23", null)]
    public void DispositionOutcomes(
        string code,
        AmqpOutcome? expected)
    {
        var fields = FrameBytes.OpenFields(FrameBytes.Parse($"005315 c0 0a 05 41 5207 40 41 0053{code}45"));

        DispositionPerformative.Read(ref fields).Outcome.Should().Be(expected);
    }

    [Fact]
    public void DispositionWithAnErrorAndARangeThatWrapsAround()
    {
        var fields = FrameBytes.OpenFields(
            FrameBytes.Parse(
                "005315 c0 1f 05 41 70fffffffe 5201 41 "
                + "005325 c0 10 01 00531d c0 0a 03 a30161 a10162 c1 01 00"));

        var disposition = DispositionPerformative.Read(ref fields);

        disposition.First.Should().Be(uint.MaxValue - 1);
        disposition.Last.Should().Be(1);
        disposition.Error!.Condition.Should().Be("a");
        disposition.Error.Description.Should().Be("b");
        disposition.Error.Details!.Count.Should().Be(0);
    }

    [Fact]
    public void DispositionThatEndsBeforeItStartsIsRefused()
    {
        var read = () =>
        {
            var fields = FrameBytes.OpenFields(FrameBytes.Parse("005315 c0 06 03 41 5207 5206"));
            return DispositionPerformative.Read(ref fields).First;
        };

        read.Should().Throw<HareProtocolException>();
    }

    [Fact]
    public void DetachWithAnError()
    {
        var fields = FrameBytes.OpenFields(FrameBytes.Parse("005316 c0 0c 03 43 41 00531d c0 04 01 a30161"));

        var detach = DetachPerformative.Read(ref fields);

        detach.Handle.Should().Be(0);
        detach.Error!.ToString().Should().Be("a");
        detach.Error.ToException("the link").Condition.Should().Be("a");
    }

    [Theory]
    [InlineData("005311 45")]
    [InlineData("005311 c0 02 01 40")]
    public void MissingMandatoryFieldIsRefused(string hex)
    {
        var read = () =>
        {
            var fields = FrameBytes.OpenFields(FrameBytes.Parse(hex));
            return BeginPerformative.Read(ref fields).NextOutgoingId;
        };

        read.Should().Throw<HareProtocolException>().WithMessage("*next-outgoing-id*");
    }

    [Theory]
    [InlineData(0u, 0u, 0)]
    [InlineData(1u, uint.MaxValue, 2)]
    [InlineData(uint.MaxValue, 1u, -2)]
    [InlineData(5u, 3u, 2)]
    public void SerialNumbersWrapAround(
        uint left,
        uint right,
        int expected) =>
        SerialNumber.Distance(left, right).Should().Be(expected);
}
