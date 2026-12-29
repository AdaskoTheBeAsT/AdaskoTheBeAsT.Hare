using System;
using System.Collections.Generic;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Test.Support;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Protocol;

/// <summary>Compares every method with bytes that were written by hand from the specification.</summary>
public sealed class MethodEncodingTest
{
    private static readonly Dictionary<string, MethodCall> Calls = new(StringComparer.Ordinal)
    {
        ["tune-ok"] = ConnectionMethods.TuneOk(new TuneSettings(2047, 131072, 60)),
        ["open"] = ConnectionMethods.Open("/"),
        ["update-secret"] = ConnectionMethods.UpdateSecret("abc", "why"),
        ["connection.close-ok"] = ConnectionMethods.CloseOk(),
        ["channel.open"] = ChannelMethods.Open(),
        ["channel.close-ok"] = ChannelMethods.CloseOk(),
        ["flow-ok"] = ChannelMethods.FlowOk(isActive: true),
        ["qos"] = ChannelMethods.Qos(300, global: true),
        ["consume"] = ChannelMethods.Consume(
            "q",
            "t",
            noAck: true,
            exclusive: false,
            new AmqpMap
            {
                {
                    "a", true
                },
            }),
        ["consume-exclusive"] = ChannelMethods.Consume("q", "t", noAck: false, exclusive: true, arguments: null),
        ["cancel"] = ChannelMethods.Cancel("t"),
        ["cancel-ok"] = ChannelMethods.CancelOk("t"),
        ["get"] = ChannelMethods.Get("q", noAck: true),
        ["recover"] = ChannelMethods.Recover(),
        ["confirm.select"] = ChannelMethods.ConfirmSelect(),
        ["tx.select"] = ChannelMethods.TxSelect(),
        ["tx.commit"] = ChannelMethods.TxCommit(),
        ["tx.rollback"] = ChannelMethods.TxRollback(),
        ["queue.declare"] = TopologyMethods.QueueDeclare(
            "q",
            passive: false,
            durable: true,
            exclusive: false,
            autoDelete: true,
            new AmqpMap
            {
                {
                    "x", 1
                },
            }),
        ["queue.declare-passive"] = TopologyMethods.QueueDeclare(
            "q",
            passive: true,
            durable: false,
            exclusive: true,
            autoDelete: false,
            arguments: null),
        ["queue.bind"] = TopologyMethods.QueueBind("q", "e", "k", arguments: null),
        ["queue.unbind"] = TopologyMethods.QueueUnbind("q", "e", "k", arguments: null),
        ["queue.purge"] = TopologyMethods.QueuePurge("q"),
        ["queue.delete"] = TopologyMethods.QueueDelete("q", ifUnused: false, ifEmpty: true),
        ["exchange.declare"] = TopologyMethods.ExchangeDeclare(
            "e",
            "topic",
            passive: false,
            durable: true,
            autoDelete: false,
            isInternal: true,
            arguments: null),
        ["exchange.delete"] = TopologyMethods.ExchangeDelete("e", ifUnused: true),
        ["exchange.bind"] = TopologyMethods.ExchangeBind("d", "s", "k", arguments: null),
        ["exchange.unbind"] = TopologyMethods.ExchangeUnbind("d", "s", "k", arguments: null),
    };

    [Theory]
    [InlineData("tune-ok", 0, "000A001F 07FF 00020000 003C")]
    [InlineData("open", 0, "000A0028 012F 00 00")]
    [InlineData("update-secret", 0, "000A0046 00000003616263 03776879")]
    [InlineData("connection.close-ok", 0, "000A0033")]
    [InlineData("channel.open", 1, "0014000A 00")]
    [InlineData("channel.close-ok", 1, "00140029")]
    [InlineData("flow-ok", 1, "00140015 01")]
    [InlineData("qos", 1, "003C000A 00000000 012C 01")]
    [InlineData("consume", 1, "003C0014 0000 0171 0174 02 00000004 0161 74 01")]
    [InlineData("consume-exclusive", 1, "003C0014 0000 0171 0174 04 00000000")]
    [InlineData("cancel", 1, "003C001E 0174 00")]
    [InlineData("cancel-ok", 1, "003C001F 0174")]
    [InlineData("get", 1, "003C0046 0000 0171 01")]
    [InlineData("recover", 1, "003C006E 01")]
    [InlineData("confirm.select", 1, "0055000A 00")]
    [InlineData("tx.select", 1, "005A000A")]
    [InlineData("tx.commit", 1, "005A0014")]
    [InlineData("tx.rollback", 1, "005A001E")]
    [InlineData("queue.declare", 1, "0032000A 0000 0171 0A 00000007 0178 49 00000001")]
    [InlineData("queue.declare-passive", 1, "0032000A 0000 0171 05 00000000")]
    [InlineData("queue.bind", 1, "00320014 0000 0171 0165 016B 00 00000000")]
    [InlineData("queue.unbind", 1, "00320032 0000 0171 0165 016B 00000000")]
    [InlineData("queue.purge", 1, "0032001E 0000 0171 00")]
    [InlineData("queue.delete", 1, "00320028 0000 0171 02")]
    [InlineData("exchange.declare", 1, "0028000A 0000 0165 05746F706963 0A 00000000")]
    [InlineData("exchange.delete", 1, "00280014 0000 0165 01")]
    [InlineData("exchange.bind", 1, "0028001E 0000 0164 0173 016B 00 00000000")]
    [InlineData("exchange.unbind", 1, "00280028 0000 0164 0173 016B 00 00000000")]
    public void WritesTheBytesOfTheSpecification(
        string name,
        int channel,
        string payload)
    {
        var expected = Convert.FromHexString(payload.Replace(" ", string.Empty, StringComparison.Ordinal));

        var frame = Wire.Encode(new MethodFrame((ushort)channel, Calls[name], maxFrameSize: 4096));

        frame.Should()
            .Equal(
            [
                0x01, 0x00, (byte)channel,
                0x00, 0x00, 0x00, (byte)expected.Length,
                .. expected,
                0xCE,
            ]);
    }

    [Fact]
    public void WritesTheStartOkOfTheSpecification()
    {
        var call = ConnectionMethods.StartOk(
            new AmqpMap
            {
                {
                    "p", "x"
                },
            },
            "PLAIN",
            [0, 97, 0, 98]);

        Wire.Encode(new MethodFrame(0, call, 4096))
            .Should()
            .Equal(
            [
                1, 0, 0, 0, 0, 0, 36,
                0, 10, 0, 11,
                0, 0, 0, 8, 1, (byte)'p', (byte)'S', 0, 0, 0, 1, (byte)'x',
                5, .. "PLAIN"u8,
                0, 0, 0, 4, 0, 97, 0, 98,
                5, .. "en_US"u8,
                206,
            ]);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(5)]
    public void WritesTheCloseMethods(int channel)
    {
        var (call, method) = channel == 0
            ? (ConnectionMethods.Close(), new byte[]
            {
                0,
                10,
                0,
                50,
            })
            : (ChannelMethods.Close(), [0, 20, 0, 40]);

        var frame = Wire.Encode(new MethodFrame((ushort)channel, call, 4096));

        frame.AsSpan(7, 7).ToArray().Should().Equal([.. method, 0, 200, 21]);
        frame.AsSpan(^5..).ToArray().Should().Equal(0, 0, 0, 0, 206);
    }

    [Fact]
    public void WritesTheProtocolHeaderAndTheHeartbeat()
    {
        Wire.Encode(default(ProtocolHeaderFrame)).Should().Equal([.. "AMQP"u8, 0, 0, 9, 1]);
        Wire.Encode(default(HeartbeatFrame)).Should().Equal(8, 0, 0, 0, 0, 0, 0, 206);
    }

    [Theory]
    [InlineData(MethodIds.BasicAck, 80, 0b01)]
    [InlineData(MethodIds.BasicNack, 120, 0b11)]
    [InlineData(MethodIds.BasicReject, 90, 0b01)]
    public void WritesTheSettleMethods(
        uint method,
        int methodNumber,
        int bits) =>
        Wire.Encode(new SettleFrame(2, method, deliveryTag: 258, multiple: true, requeue: true))
            .Should()
            .Equal(
                1,
                0,
                2,
                0,
                0,
                0,
                13,
                0,
                60,
                0,
                (byte)methodNumber,
                0,
                0,
                0,
                0,
                0,
                0,
                1,
                2,
                (byte)bits,
                206);

    [Fact]
    public void RefusesArgumentsThatDoNotFitIntoOneFrame()
    {
        var call = TopologyMethods.QueueBind(
            "q",
            "e",
            "k",
            new AmqpMap
            {
                {
                    "a", new string('x', 5000)
                },
            });

        FluentActions.Invoking(() => Wire.Encode(new MethodFrame(1, call, 4096)))
            .Should()
            .Throw<ArgumentException>()
            .WithMessage("*queue.bind*4096*");
    }

    [Fact]
    public void RefusesNamesOfMoreThan255Bytes()
    {
        Wire.Encode(new MethodFrame(1, TopologyMethods.QueuePurge(new string('x', 255)), 4096)).Should().HaveCount(271);

        FluentActions.Invoking(() => Wire.Encode(
                new MethodFrame(1, TopologyMethods.QueuePurge(new string('ż', 128)), 4096)))
            .Should()
            .Throw<ArgumentException>();
    }

    [Fact]
    public void DescribesTheClientForTheBroker()
    {
        var properties = ConnectionMethods.CreateClientProperties("orders");

        properties["product"].AsString().Should().Be("AdaskoTheBeAsT.Hare");
        properties["connection_name"].AsString().Should().Be("orders");
        properties["capabilities"].AsMap()["authentication_failure_close"].AsBoolean().Should().BeTrue();
        properties["capabilities"].AsMap().Count.Should().Be(7);
        ConnectionMethods.CreateClientProperties(clientName: null).ContainsKey("connection_name").Should().BeFalse();
    }
}
